package indexerv2

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	pb "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
	"github.com/gateway-fm/chain-indexer/internal/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// partitionedPool is migratedPool with the history cut into range partitions
// of size blocks, created through block upto, as a retained history is laid
// out: every partition has its own hash key and block indexes. Only the
// genesis block is stored; the legacy partition ends below 3*size.
func partitionedPool(t *testing.T, size, upto uint64) *pgxpool.Pool {
	t.Helper()
	pool := migratedPool(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `INSERT INTO blocks(number,hash,parent_hash,timestamp,gas_used,gas_limit,transaction_count)
 VALUES (0,'0x'||lpad(to_hex(4096),64,'0'),'0x'||repeat('00',32),1700000000,0,30000000,0)`)
	require.NoError(t, err)
	d, err := db.New(pool.Config().ConnString())
	require.NoError(t, err)
	defer d.Close()
	// RunRetention cuts the legacy partition on its first pass; a window far
	// past the history prunes nothing.
	cutCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.RunRetention(cutCtx, db.RetentionConfig{RetainBlocks: 1 << 40, PartitionBlocks: size, Interval: time.Hour, EnsureInterval: time.Hour})
	}()
	deadline := time.Now().Add(30 * time.Second)
	for {
		cut, err := d.HistoryCut(ctx)
		require.NoError(t, err)
		if cut {
			break
		}
		require.True(t, time.Now().Before(deadline), "the history was not cut")
		time.Sleep(50 * time.Millisecond)
	}
	stop()
	<-done
	for {
		made, err := d.EnsurePartitionsAhead(ctx, upto, size)
		require.NoError(t, err)
		if made == 0 {
			break
		}
	}
	return pool
}

var partitionBound = regexp.MustCompile(`FROM \((MINVALUE|'?(\d+)'?)\) TO \((MAXVALUE|'?(\d+)'?)\)`)

// scannedPartitions plans sql for args and returns the block range [lo, hi)
// of every partition of table the plan reads, keyed by relation name.
func scannedPartitions(t *testing.T, pool *pgxpool.Pool, table, sql string, args []any) map[string][2]int64 {
	t.Helper()
	ctx := context.Background()
	var raw string
	require.NoError(t, pool.QueryRow(ctx, `EXPLAIN (FORMAT JSON) `+sql, args...).Scan(&raw))
	names := map[string]bool{}
	var walk func(any)
	walk = func(n any) {
		switch x := n.(type) {
		case map[string]any:
			if r, ok := x["Relation Name"].(string); ok {
				names[r] = true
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
	out := map[string][2]int64{}
	for name := range names {
		if !strings.HasPrefix(name, table+"_") {
			continue
		}
		var bound *string
		require.NoError(t, pool.QueryRow(ctx, `SELECT pg_get_expr(relpartbound, oid) FROM pg_class WHERE relname=$1`, name).Scan(&bound))
		if bound == nil {
			continue // not a partition (blocks joined by number, say)
		}
		m := partitionBound.FindStringSubmatch(*bound)
		require.NotNil(t, m, "partition bound %q", *bound)
		lo, hi := int64(-1<<62), int64(1<<62)
		if m[2] != "" {
			lo, _ = strconv.ParseInt(m[2], 10, 64)
		}
		if m[4] != "" {
			hi, _ = strconv.ParseInt(m[4], 10, 64)
		}
		out[name] = [2]int64{lo, hi}
	}
	return out
}

// seedSpread stores blocks 1..n with one transaction each from 0xaaa..1 (to
// 0xbbb..2), one log of it with topic1 set, one token transfer and one
// internal call, so every historical family has a row in every partition.
func seedSpread(t *testing.T, pool *pgxpool.Pool, n int) {
	t.Helper()
	seedHistory(t, pool, n, 1_700_000_000)
	ctx := context.Background()
	for _, q := range []string{
		`UPDATE logs SET topic1='0x'||repeat('22',32), timestamp=1700000000+block_number`,
		`INSERT INTO token_transfers(tx_hash,log_index,token_address,from_address,to_address,value,block_number,timestamp)
		 SELECT hash,0,'0xccc0000000000000000000000000000000000003',from_address,to_address,1,block_number,block_timestamp FROM transactions`,
		`INSERT INTO internal_transactions(tx_hash,block_number,trace_address,from_address,to_address,value,timestamp)
		 SELECT hash,block_number,'0',to_address,from_address,0,block_timestamp FROM transactions`,
		`ANALYZE`,
	} {
		_, err := pool.Exec(ctx, q)
		require.NoError(t, err, q)
	}
}

// A block bound prunes the partitions beyond it only when PostgreSQL compares
// the partition key directly. A read whose range stops short of the head, or
// starts above the lowest stored block, must not read the partitions past
// that bound: they hold rows the read filters out one by one, every one of
// them, and a past range far below the head times out. Partitions above the
// head are empty, and a bound at the head may leave them in.
func TestScanReadsOnlyThePartitionsOfItsRange(t *testing.T) {
	const size, head = 100, 1000
	pool := partitionedPool(t, size, head+3*size)
	seedSpread(t, pool, head)
	u := func(v uint64) *uint64 { return &v }
	type read struct {
		name     string
		family   string
		where    string
		args     []any
		blocks   *pb.BlockRange
		anchor   uint64
		order    pb.Order
		count    bool
		from, to int64 // the rows' block range: no partition outside it is read
	}
	topic := "0x" + strings.Repeat("22", 32)
	var reads []read
	for _, order := range []pb.Order{pb.Order_ORDER_DESCENDING, pb.Order_ORDER_ASCENDING} {
		for _, family := range []string{"blocks", "transactions", "logs", "transfers", "internals"} {
			reads = append(reads,
				read{name: "past range", family: family, blocks: &pb.BlockRange{FromBlock: u(500), ToBlock: u(599)}, anchor: head, order: order, from: 500, to: 599},
				read{name: "recent range", family: family, blocks: &pb.BlockRange{FromBlock: u(head - 50)}, anchor: head, order: order, from: head - 50, to: head},
				read{name: "past anchor", family: family, anchor: 700, order: order, from: 0, to: 700},
				read{name: "to only", family: family, blocks: &pb.BlockRange{ToBlock: u(350)}, anchor: head, order: order, from: 0, to: 350},
			)
		}
		reads = append(reads,
			read{name: "any_indexed_topic over 1000 blocks", family: "logs", where: "(r.topic1=ANY(@1@::text[]) OR r.topic2=ANY(@1@::text[]) OR r.topic3=ANY(@1@::text[]))", args: []any{[]string{topic}},
				blocks: &pb.BlockRange{FromBlock: u(300), ToBlock: u(399)}, anchor: head, order: order, from: 300, to: 399},
			read{name: "one block", family: "transfers", blocks: &pb.BlockRange{FromBlock: u(420), ToBlock: u(420)}, anchor: head, order: order, from: 420, to: 420},
		)
	}
	reads = append(reads,
		read{name: "count of a past range", family: "transactions", blocks: &pb.BlockRange{FromBlock: u(500), ToBlock: u(599)}, anchor: head, count: true, from: 500, to: 599},
		read{name: "count of one old block", family: "transfers", blocks: &pb.BlockRange{FromBlock: u(420), ToBlock: u(420)}, anchor: head, count: true, from: 420, to: 420},
	)
	for _, r := range reads {
		rec := &statementTx{}
		tx, err := pool.BeginTx(context.Background(), pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		require.NoError(t, err)
		rec.Tx = tx
		v := &snapshot{ctx: context.Background(), tx: rec, cleanup: func() {}, cancel: func() {}, anchor: &pb.ReadAt{BlockNumber: r.anchor}, head: head}
		q := query{family: r.family, where: r.where, args: r.args, blocks: r.blocks, page: &pb.PageRequest{PageSize: 10, Order: r.order},
			consistency: pb.Consistency_CONSISTENCY_SNAPSHOT, aggregate: r.count}
		rows, _, err := v.scan(q, r.count)
		_ = tx.Rollback(context.Background())
		require.NoError(t, err, "%s %s %v", r.name, r.family, r.order)
		require.NotEmpty(t, rows, "%s %s %v matched nothing", r.name, r.family, r.order)
		require.Len(t, rec.sql, 1)
		args := rec.args[0]
		for _, a := range args {
			_, mode := a.(pgx.QueryExecMode)
			require.False(t, mode, "%s %s %v is planned per call, not from the statement cache", r.name, r.family, r.order)
		}
		table := map[string]string{"blocks": "blocks", "transactions": "transactions", "logs": "logs", "transfers": "token_transfers", "internals": "internal_transactions"}[r.family]
		parts := scannedPartitions(t, pool, table, rec.sql[0], args)
		require.NotEmpty(t, parts)
		var outside []string
		for name, b := range parts {
			// Partitions created ahead of the head hold no row to filter out.
			if b[0] > head {
				continue
			}
			if b[1] <= r.from || b[0] > r.to {
				outside = append(outside, name)
			}
		}
		sort.Strings(outside)
		require.Empty(t, outside, "%s %s %v reads partitions outside [%d, %d]:\n%s", r.name, r.family, r.order, r.from, r.to, rec.sql[0])
	}
}

// A hash lookup checks the block range before it decodes a row: a hash above
// read_at, or below the range, is not found, however large its stored row.
func TestHashLookupLeavesRowsOutsideTheRangeUndecoded(t *testing.T) {
	pool := migratedPool(t)
	seedHistory(t, pool, 20, 1_700_000_000)
	ctx := context.Background()
	// Transaction 15 carries an input past the field limit.
	_, err := pool.Exec(ctx, `UPDATE transactions SET input_data='0x'||repeat('ab', $1) WHERE block_number=15`, maxField+1)
	require.NoError(t, err)
	hash := func(i int) string { return fmt.Sprintf("0x%064x", 4096+i) }
	v := snapshotOn(t, pool, func(tx pgx.Tx) pgx.Tx { return tx }, 10)
	rows, _, err := v.scan(query{family: "transactions", where: "r.hash=@1@", args: []any{hash(15)}, anyBlock: true, retain: true, consistency: pb.Consistency_CONSISTENCY_SNAPSHOT}, true)
	require.NoError(t, err, "a transaction above read_at is not found")
	require.Empty(t, rows)
	v = snapshotOn(t, pool, func(tx pgx.Tx) pgx.Tx { return tx }, 20)
	rows, _, err = v.scan(query{family: "transactions", where: "r.hash=ANY(@1@::text[])", args: []any{[]string{hash(3), hash(15)}}, anyBlock: true, retain: true,
		blocks: &pb.BlockRange{ToBlock: ptr(uint64(10))}, consistency: pb.Consistency_CONSISTENCY_SNAPSHOT}, true)
	require.NoError(t, err, "a batch with a hash outside the range answers for the others")
	require.Len(t, rows, 1)
	require.Equal(t, uint64(3), rows[0].(*pb.Transaction).GetKey().GetBlockNumber())
}

func ptr[T any](v T) *T { return &v }

// A transaction-hash filter whose hash names no transaction at or below the
// anchor matches no row, so the read issues no statement for its rows: logs
// have no tx_hash index, and an any_indexed_topic read would walk every log
// partition to find nothing.
func TestMissingTransactionHashReadsNoRows(t *testing.T) {
	pool := migratedPool(t)
	seedHistory(t, pool, 50, 1_700_000_000)
	missing := make([]byte, 32)
	missing[0] = 0xee
	topic := &pb.HashSet{Hashes: [][]byte{make([]byte, 32)}}
	for _, f := range []*pb.LogFilter{{TransactionHash: missing}, {TransactionHash: missing, AnyIndexedTopic: topic}} {
		for _, count := range []bool{false, true} {
			rec := &statementTx{}
			v := snapshotOn(t, pool, func(tx pgx.Tx) pgx.Tx { rec.Tx = tx; return rec }, 50)
			v.head = 50
			require.NoError(t, v.refineRequestScope(nil, nil, f.TransactionHash))
			q := query{family: "logs", page: &pb.PageRequest{PageSize: 10}, consistency: pb.Consistency_CONSISTENCY_SNAPSHOT, aggregate: count}
			q.match = func(m proto.Message) bool { return matchesLog(f, m.(*pb.Log)) }
			var err error
			q.where, q.args, q.pinned, err = v.logQuery(f)
			require.NoError(t, err)
			rows, p, err := v.scan(q, count)
			require.NoError(t, err)
			require.Empty(t, rows)
			require.Equal(t, pb.EndedAt_ENDED_AT_END_OF_RANGE, p.GetEndedAt())
			require.Nil(t, p.GetNextStartAfter())
			for _, s := range rec.sql {
				require.NotContains(t, s, "FROM logs", "a statement read logs for a hash with no transaction")
			}
		}
	}
}

// A transaction hash stored in two blocks, possible only in an inconsistent
// dataset since hash keys are per partition, resolves to its newest block in
// the range, whether the set is probed in one statement or in windows.
func TestHashBlocksResolveADuplicateToItsNewestBlock(t *testing.T) {
	pool := partitionedPool(t, 100, 600)
	seedHistory(t, pool, 500, 1_700_000_000)
	dup, other := fmt.Sprintf("0x%064x", 4096+450), fmt.Sprintf("0x%064x", 4096+30)
	// A copy of block 450's transaction in block 120, another partition.
	_, err := pool.Exec(context.Background(), `INSERT INTO transactions(hash,block_number,block_timestamp,tx_index,from_address,to_address,value,gas_used,gas_price,status)
 VALUES ($1,120,1700000120,1,'0xaaa0000000000000000000000000000000000001','0xbbb0000000000000000000000000000000000002',1,21000,1,1)`, dup)
	require.NoError(t, err)
	defer func(w uint64, d int) { hashBlocksWindow, hashBlocksDirect = w, d }(hashBlocksWindow, hashBlocksDirect)
	u := func(v uint64) *uint64 { return &v }
	for _, direct := range []int{64, 0} {
		hashBlocksWindow, hashBlocksDirect = 7, direct
		v := snapshotOn(t, pool, func(tx pgx.Tx) pgx.Tx { return tx }, 500)
		got, err := v.hashBlocks([]string{dup, other}, nil, nil)
		require.NoError(t, err)
		require.ElementsMatch(t, []int64{450, 30}, got, "direct up to %d", direct)
		got, err = v.hashBlocks([]string{dup}, &pb.BlockRange{ToBlock: u(200)}, nil)
		require.NoError(t, err)
		require.Equal(t, []int64{120}, got, "the newest copy in the range, direct up to %d", direct)
	}
}

// A V2 read runs with JIT compilation off. Its statements are bounded (at
// most 20,000 rows, 3 s), and PostgreSQL starts JIT from a plan's cost
// estimate: a count's custom plan over a wide range easily passes
// jit_above_cost and then spends half a second compiling for a 90 ms read.
func TestSnapshotReadsWithoutJIT(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	seedHistory(t, pool, 5, 1_700_000_000)
	_, err := pool.Exec(ctx, `INSERT INTO blocks(number,hash,parent_hash,timestamp,gas_used,gas_limit,transaction_count) VALUES (0,'0x'||repeat('00',32),'0x'||repeat('00',32),1700000000,0,30000000,0);
 UPDATE indexer_dataset_metadata SET chain_id='31337',genesis_hash=decode(repeat('00',32),'hex') WHERE id=1`)
	require.NoError(t, err)
	d, err := db.New(pool.Config().ConnString())
	require.NoError(t, err)
	defer d.Close()
	s := New(d, nil, func() bool { return true })
	v, err := s.begin(ctx, &pb.ListBlocksRequest{}, nil, nil)
	require.NoError(t, err)
	defer v.close()
	var jit string
	require.NoError(t, v.tx.QueryRow(v.ctx, `SELECT current_setting('jit')`).Scan(&jit))
	require.Equal(t, "off", jit)
}

// contracts and tokens are not partitioned and never pruned: rows lie below
// the lowest stored block, so neither bound may be written +0, which would
// walk the block index past the range (to the 3 s timeout on a long chain).
func TestUnpartitionedFamiliesKeepBothBoundsPlain(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `INSERT INTO contracts(address,bytecode,creator,creation_tx,block_number)
 SELECT '0xcd'||lpad(to_hex(i),38,'0'),'0x60','0xaaa0000000000000000000000000000000000001','0x'||lpad(to_hex(i),64,'0'),i FROM generate_series(1,1000) i;
 INSERT INTO tokens(address,symbol,name,decimals,token_type,total_supply,holder_count,transfer_count,block_number)
 SELECT '0xcd'||lpad(to_hex(i),38,'0'),'T','T',18,'ERC20',1,1,1,i FROM generate_series(1,1000) i`)
	require.NoError(t, err)
	u := func(v uint64) *uint64 { return &v }
	for _, family := range []string{"contracts", "tokens"} {
		for _, order := range []pb.Order{pb.Order_ORDER_DESCENDING, pb.Order_ORDER_ASCENDING} {
			rec := &statementTx{}
			v := snapshotOn(t, pool, func(tx pgx.Tx) pgx.Tx { rec.Tx = tx; return rec }, 1000)
			// A pruned history: the lowest stored block is 500, the range
			// [500, 700] starts at it and ends below the head.
			v.head, v.lowest, v.history = 1000, 500, 500
			rows, _, err := v.scan(query{family: family, blocks: &pb.BlockRange{ToBlock: u(700)}, page: &pb.PageRequest{PageSize: 10, Order: order}, consistency: pb.Consistency_CONSISTENCY_CURRENT}, false)
			require.NoError(t, err)
			require.Len(t, rows, 10)
			require.NotContains(t, rec.sql[0], "+0", "%s %v", family, order)
		}
	}
}
