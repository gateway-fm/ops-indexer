package indexerv2

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	pb "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// branchAddr is address i of the seeded pool, as bytes.
func branchAddr(i int) []byte {
	b := make([]byte, 20)
	b[0], b[19] = 0xab, byte(i)
	return b
}

// seedBranchChain writes 300 blocks with three transactions each among seven
// addresses, every 17th a contract creation (with its contracts row), a token
// transfer on every 4th and an internal call on every 3rd, so every filter
// below matches rows spread over the whole range, some in both branches.
func seedBranchChain(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	addr := func(expr string) string { return `'0xab' || lpad('', 36, '0') || lpad(to_hex(` + expr + `), 2, '0')` }
	for _, q := range []string{
		`INSERT INTO blocks(number,hash,parent_hash,timestamp,gas_used,gas_limit,transaction_count)
		 SELECT n, '0x'||lpad(to_hex(n+4096),64,'0'), '0x'||lpad(to_hex(n+4095),64,'0'), 1700000000+2*n, 0, 30000000, 3 FROM generate_series(1,300) n`,
		`INSERT INTO transactions(hash,block_number,block_timestamp,tx_index,from_address,to_address,value,gas_used,gas_price,status)
		 SELECT '0x'||md5('t'||i)||md5('u'||i), n, 1700000000+2*n, k, ` + addr("(i*5)%7") + `,
		        CASE WHEN i%17=0 THEN NULL ELSE ` + addr("(i*3+1)%7") + ` END, 1, 21000, 1, 1
		 FROM generate_series(1,300) n, generate_series(0,2) k, LATERAL (SELECT n*3+k AS i) x`,
		`INSERT INTO contracts(address,bytecode,creator,creation_tx,block_number)
		 SELECT '0xcd'||lpad(to_hex(i),38,'0'), '0x60', t.from_address, t.hash, t.block_number
		 FROM transactions t, LATERAL (SELECT t.block_number*3+t.tx_index AS i) x WHERE t.to_address IS NULL`,
		`INSERT INTO token_transfers(tx_hash,log_index,token_address,from_address,to_address,value,block_number,timestamp)
		 SELECT hash, tx_index, '0xcc'||repeat('0',37)||(tx_index%2), from_address, COALESCE(to_address, from_address), 1, block_number, block_timestamp
		 FROM transactions WHERE (block_number*3+tx_index)%4=0`,
		`INSERT INTO internal_transactions(tx_hash,block_number,trace_address,from_address,to_address,value,timestamp)
		 SELECT hash, block_number, '0', COALESCE(to_address, from_address), from_address, 0, block_timestamp
		 FROM transactions WHERE (block_number*3+tx_index)%3=0`,
	} {
		_, err := pool.Exec(context.Background(), q)
		require.NoError(t, err, q)
	}
}

// pageAll reads every page of q at the given size, in its own snapshot per
// page as a client would, and returns the keys in order.
func pageAll(t *testing.T, pool *pgxpool.Pool, q query, size int32, order pb.Order) []string {
	t.Helper()
	ctx := context.Background()
	var keys []string
	var after *pb.Key
	for pages := 0; pages < 1000; pages++ {
		tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		require.NoError(t, err)
		s := &snapshot{ctx: ctx, tx: tx, cleanup: func() {}, cancel: func() {}, anchor: &pb.ReadAt{BlockNumber: 300}}
		q.page = &pb.PageRequest{PageSize: size, Order: order, StartAfter: after}
		rows, p, err := s.scan(q, false)
		_ = tx.Rollback(ctx)
		require.NoError(t, err)
		for _, m := range rows {
			keys = append(keys, factKey(m))
		}
		if p.NextStartAfter == nil {
			return keys
		}
		after = p.NextStartAfter
	}
	t.Fatal("paging did not end")
	return nil
}

func factKey(m proto.Message) string {
	switch x := m.(type) {
	case *pb.Transaction:
		return fmt.Sprintf("tx %d/%d", x.GetKey().GetBlockNumber(), x.GetKey().GetTransactionIndex())
	case *pb.TokenTransfer:
		return fmt.Sprintf("transfer %d/%d", x.GetKey().GetBlockNumber(), x.GetKey().GetLogIndex())
	case *pb.InternalTransaction:
		return fmt.Sprintf("internal %d/%x/%s", x.GetKey().GetBlockNumber(), x.GetKey().GetTransactionHash(), x.GetKey().GetTraceAddress())
	}
	return fmt.Sprintf("%T", m)
}

// A filter read as ordered, limited branches, and in block windows (RD-1721),
// returns exactly the pages of the same filter read as one OR statement: same
// rows, same order, each row once, at every page size and in both orders.
func TestScanBranchesReturnTheSamePages(t *testing.T) {
	pool := migratedPool(t)
	seedBranchChain(t, pool)
	one := &pb.AddressSet{Addresses: [][]byte{branchAddr(3)}}
	two := &pb.AddressSet{Addresses: [][]byte{branchAddr(1), branchAddr(3)}}
	// The contracts created by transactions 17 and 34.
	created := &pb.AddressSet{Addresses: [][]byte{mustHex(t, fmt.Sprintf("0xcd%038x", 17)), mustHex(t, fmt.Sprintf("0xcd%038x", 34))}}
	hashes := &pb.HashSet{Hashes: [][]byte{mustHex(t, "0x"+md5Hex("t30")+md5Hex("u30")), mustHex(t, "0x"+md5Hex("t31")+md5Hex("u31"))}}
	txFilters := map[string]*pb.TransactionFilter{
		"any_party one":           {AnyParty: one},
		"any_party two":           {AnyParty: two},
		"any_party created":       {AnyParty: created},
		"match_any":               {MatchAny: &pb.TransactionMatchAny{From: one, To: two, TransactionHashes: hashes}},
		"match_any single":        {MatchAny: &pb.TransactionMatchAny{To: one}},
		"any_party and match_any": {AnyParty: two, MatchAny: &pb.TransactionMatchAny{From: one, TransactionHashes: hashes}},
		"from and to":             {From: one, To: &pb.AddressSet{Addresses: [][]byte{branchAddr(0), branchAddr(3)}}},
	}
	for name, f := range txFilters {
		f := f
		t.Run("transactions "+name, func(t *testing.T) {
			ref := query{family: "transactions", match: func(m proto.Message) bool { return matchesTx(f, m.(*pb.Transaction)) }}
			ref.where, ref.args = txSourceWhere(f)
			got := ref
			got.where, got.branches, got.args = txSourceQuery(f)
			assertSamePages(t, pool, ref, got)
		})
	}
	transferFilters := map[string]*pb.TransferFilter{
		"any_party one":        {AnyParty: one},
		"any_party two tokens": {AnyParty: two, Tokens: &pb.AddressSet{Addresses: [][]byte{mustHex(t, "0xcc"+repeat0(37)+"1")}}},
	}
	for name, f := range transferFilters {
		f := f
		t.Run("transfers "+name, func(t *testing.T) {
			match := func(m proto.Message) bool { return matchesTransfer(f, m.(*pb.TokenTransfer)) }
			ref := query{family: "transfers", match: match}
			got := query{family: "transfers", match: match}
			got.where, got.branches, got.args = transferSourceQuery(f)
			assertSamePages(t, pool, ref, got)
		})
	}
	for name, f := range map[string]*pb.InternalFilter{"any_party one": {AnyParty: one}, "any_party two": {AnyParty: two}} {
		f := f
		t.Run("internals "+name, func(t *testing.T) {
			match := func(m proto.Message) bool { return matchesInternal(f, m.(*pb.InternalTransaction)) }
			ref := query{family: "internals", match: match}
			got := query{family: "internals", match: match}
			got.where, got.branches, got.args = internalSourceQuery(f)
			assertSamePages(t, pool, ref, got)
		})
	}
}

func assertSamePages(t *testing.T, pool *pgxpool.Pool, ref, got query) {
	t.Helper()
	for _, order := range []pb.Order{pb.Order_ORDER_DESCENDING, pb.Order_ORDER_ASCENDING} {
		want := pageAll(t, pool, ref, 100, order)
		require.NotEmpty(t, want, "the reference matched nothing")
		seen := map[string]bool{}
		for _, k := range want {
			require.False(t, seen[k], "reference repeats %s", k)
			seen[k] = true
		}
		// In one window, and in windows of 1 and 7 blocks that double, so
		// pages start, continue and end inside and across windows.
		for _, window := range []uint64{0, 1, 7} {
			got.window = window
			for _, size := range []int32{1, 7, 100} {
				require.Equal(t, want, pageAll(t, pool, got, size, order), "order %v, page size %d, window %d", order, size, window)
			}
		}
	}
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.TrimPrefix(s, "0x"))
	require.NoError(t, err)
	return b
}

func md5Hex(s string) string { h := md5.Sum([]byte(s)); return hex.EncodeToString(h[:]) }

func repeat0(n int) string { return strings.Repeat("0", n) }

// hashBlocks resolves a transaction-hash set newest first in growing block
// windows and stops probing once every hash is found (RD-1721). It returns
// exactly the blocks one statement over the whole range returns, with or
// without a block range or block, for hashes found, missing and repeated.
func TestHashBlocksMatchesOneStatement(t *testing.T) {
	pool := migratedPool(t)
	seedBranchChain(t, pool)
	defer func(w uint64, d int) { hashBlocksWindow, hashBlocksDirect = w, d }(hashBlocksWindow, hashBlocksDirect)
	ctx := context.Background()
	var hashes []string
	for _, i := range []int{3, 4, 30, 31, 300, 451, 600, 899, 902} {
		hashes = append(hashes, "0x"+md5Hex(fmt.Sprintf("t%d", i))+md5Hex(fmt.Sprintf("u%d", i)))
	}
	hashes = append(hashes, "0x"+repeat0(64))
	u := func(v uint64) *uint64 { return &v }
	cases := []struct {
		name  string
		r     *pb.BlockRange
		block *uint64
	}{
		{"whole range", nil, nil},
		{"block range", &pb.BlockRange{FromBlock: u(10), ToBlock: u(200)}, nil},
		{"open range", &pb.BlockRange{FromBlock: u(150)}, nil},
		{"one block", nil, u(100)},
		{"empty range", &pb.BlockRange{FromBlock: u(400)}, nil},
	}
	// Window 0 is the direct statement for a small set.
	for _, window := range []uint64{0, 1, 7, 1 << 16} {
		hashBlocksWindow, hashBlocksDirect = max(window, 1), 0
		if window == 0 {
			hashBlocksDirect = 64
		}
		for _, c := range cases {
			tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
			require.NoError(t, err)
			s := &snapshot{ctx: ctx, tx: tx, cleanup: func() {}, cancel: func() {}, anchor: &pb.ReadAt{BlockNumber: 300}}
			got, err := s.hashBlocks(hashes, c.r, c.block)
			require.NoError(t, err)
			lo, hi := uint64(0), uint64(300)
			if c.r != nil && c.r.FromBlock != nil {
				lo = *c.r.FromBlock
			}
			if c.r != nil && c.r.ToBlock != nil {
				hi = *c.r.ToBlock
			}
			if c.block != nil {
				lo, hi = max(lo, *c.block), min(hi, *c.block)
			}
			var want []int64
			rows, err := tx.Query(ctx, `SELECT DISTINCT block_number FROM transactions WHERE hash=ANY($1::text[]) AND block_number BETWEEN $2 AND $3`, hashes, int64(lo), int64(hi))
			require.NoError(t, err)
			for rows.Next() {
				var n int64
				require.NoError(t, rows.Scan(&n))
				want = append(want, n)
			}
			rows.Close()
			_ = tx.Rollback(ctx)
			require.ElementsMatch(t, want, got, "window %d, %s", window, c.name)
		}
	}
}

// windowFor reads a busy address set in block windows sized for about two
// pages at its density, and a sparse one in one statement.
func TestWindowForSizesFromStoredCounts(t *testing.T) {
	pool := migratedPool(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `INSERT INTO address_stats(address, tx_count) VALUES ($1, 300000), ($2, 10), ($3, 2000), ($4, 2001)`, hexString(branchAddr(1)), hexString(branchAddr(2)), hexString(branchAddr(3)), hexString(branchAddr(4)))
	require.NoError(t, err)
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	s := &snapshot{ctx: ctx, tx: tx, cleanup: func() {}, cancel: func() {}, anchor: &pb.ReadAt{BlockNumber: 1_000_000}}
	busy, _, err := s.windowFor("tx_count", nil, nil, &pb.AddressSet{Addresses: [][]byte{branchAddr(1)}}, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(minScanWindow), busy, "a page of 26 rows at 0.3 per block needs about 173 blocks; the floor is the minimum window")
	sparse, sparseSmall, err := s.windowFor("tx_count", nil, &pb.AddressSet{Addresses: [][]byte{branchAddr(2)}})
	require.NoError(t, err)
	require.Zero(t, sparse)
	require.True(t, sparseSmall, "10 rows read in one statement")
	unknown, unknownSmall, err := s.windowFor("tx_count", nil, &pb.AddressSet{Addresses: [][]byte{branchAddr(5)}})
	require.NoError(t, err)
	require.Zero(t, unknown)
	require.True(t, unknownSmall)
	none, _, err := s.windowFor("tx_count", nil, nil, nil)
	require.NoError(t, err)
	require.Zero(t, none)
	// At most windowMinRows rows read unwindowed, however dense.
	small, isSmall, err := s.windowFor("tx_count", nil, &pb.AddressSet{Addresses: [][]byte{branchAddr(3)}})
	require.NoError(t, err)
	require.Zero(t, small)
	require.True(t, isSmall)
	s.anchor.BlockNumber = 50_000
	larger, largerSmall, err := s.windowFor("tx_count", nil, &pb.AddressSet{Addresses: [][]byte{branchAddr(4)}})
	require.NoError(t, err)
	require.Equal(t, uint64(minScanWindow), larger)
	require.False(t, largerSmall)
	both, _, err := s.windowFor("tx_count", &pb.PageRequest{PageSize: 100}, &pb.AddressSet{Addresses: [][]byte{branchAddr(1)}}, &pb.AddressSet{Addresses: [][]byte{branchAddr(2)}})
	require.NoError(t, err)
	require.Equal(t, uint64(minScanWindow), both)
}

// A folded query is the same filter as one OR condition after its shared ones.
func TestFoldBranches(t *testing.T) {
	q := query{where: "r.status=@1@", branches: []string{"r.from_address=@2@", "r.to_address=@2@"}}
	q.foldBranches()
	require.Equal(t, "r.status=@1@ AND (r.from_address=@2@ OR r.to_address=@2@)", q.where)
	require.Nil(t, q.branches)
	q = query{branches: []string{"a", "b"}}
	q.foldBranches()
	require.Equal(t, "(a OR b)", q.where)
}

// A count reads its rows in one statement that joins their blocks inside the
// scan, with an any_party filter's branches folded into one OR. Joined after
// a page, as a page's few rows are, thousands of counted rows made the planner
// hash or merge the whole blocks table.
func TestCountJoinsBlocksInsideOneStatement(t *testing.T) {
	pool := migratedPool(t)
	seedBranchChain(t, pool)
	f := &pb.TransactionFilter{AnyParty: &pb.AddressSet{Addresses: [][]byte{branchAddr(1), branchAddr(3)}}}
	match := func(m proto.Message) bool { return matchesTx(f, m.(*pb.Transaction)) }
	list := query{family: "transactions", match: match}
	list.where, list.branches, list.args = txSourceQuery(f)
	want := pageAll(t, pool, list, 100, pb.Order_ORDER_DESCENDING)
	require.NotEmpty(t, want)

	rec := &statementTx{}
	v := snapshotOn(t, pool, func(tx pgx.Tx) pgx.Tx { rec.Tx = tx; return rec }, 300)
	count := query{family: "transactions", aggregate: true, consistency: pb.Consistency_CONSISTENCY_SNAPSHOT, match: match}
	count.where, count.branches, count.args = txSourceQuery(f)
	rows, _, err := v.scan(count, true)
	require.NoError(t, err)
	require.Len(t, rows, len(want))
	require.Len(t, rec.sql, 1)
	require.NotContains(t, rec.sql[0], "UNION")
	require.Contains(t, rec.sql[0], "FROM transactions r JOIN blocks b ON b.number=r.block_number WHERE")
}

// A filter with few rows (windowFor's small) reads them all in one statement
// and sorts them: its first order key is written +0, so the planner cannot
// read a block-ordered index past most of the range to find a page of them.
// The pages are those of the reference read.
func TestFewRowsSortAllOfThem(t *testing.T) {
	pool := migratedPool(t)
	seedBranchChain(t, pool)
	f := &pb.TransactionFilter{MatchAny: &pb.TransactionMatchAny{From: &pb.AddressSet{Addresses: [][]byte{branchAddr(1), branchAddr(3)}}, To: &pb.AddressSet{Addresses: [][]byte{branchAddr(2)}}}}
	match := func(m proto.Message) bool { return matchesTx(f, m.(*pb.Transaction)) }
	ref := query{family: "transactions", match: match}
	ref.where, ref.args = txSourceWhere(f)
	got := query{family: "transactions", match: match}
	got.where, got.branches, got.args = txSourceQuery(f)
	got.readFew()
	require.True(t, got.few)
	require.Nil(t, got.branches)
	for _, order := range []pb.Order{pb.Order_ORDER_DESCENDING, pb.Order_ORDER_ASCENDING} {
		want := pageAll(t, pool, ref, 100, order)
		require.NotEmpty(t, want)
		for _, size := range []int32{1, 7, 100} {
			require.Equal(t, want, pageAll(t, pool, got, size, order), "order %v, page size %d", order, size)
		}
	}
	rec := &statementTx{}
	v := snapshotOn(t, pool, func(tx pgx.Tx) pgx.Tx { rec.Tx = tx; return rec }, 300)
	got.page = &pb.PageRequest{PageSize: 10}
	_, _, err := v.scan(got, false)
	require.NoError(t, err)
	require.Contains(t, rec.sql[0], "ORDER BY r.block_number+0 DESC,r.tx_index DESC")
}

// A transaction any_party filter also admits every contract creation (its
// SQL has r.to_address IS NULL), which windowFor's count of the address set
// leaves out. Its few-row read keeps the creations as their own ordered
// branch instead of sorting every creation in the range.
func TestAnyPartyKeepsItsCreationBranch(t *testing.T) {
	require.False(t, txReadsFew(&pb.TransactionFilter{AnyParty: &pb.AddressSet{Addresses: [][]byte{branchAddr(1)}}}, true))
	require.False(t, txReadsFew(&pb.TransactionFilter{MatchAny: &pb.TransactionMatchAny{From: &pb.AddressSet{Addresses: [][]byte{branchAddr(1)}}}}, false))
	require.True(t, txReadsFew(&pb.TransactionFilter{MatchAny: &pb.TransactionMatchAny{From: &pb.AddressSet{Addresses: [][]byte{branchAddr(1)}}}}, true))
	require.True(t, txReadsFew(&pb.TransactionFilter{From: &pb.AddressSet{Addresses: [][]byte{branchAddr(1)}}}, true))
}

// A count pinned to the blocks of a transaction-hash set reads few rows: it
// keeps the page shape, its rows chosen from the fact table and joined to
// their blocks after, which a join inside the scan made slower.
func TestPinnedCountJoinsBlocksAfter(t *testing.T) {
	pool := migratedPool(t)
	seedBranchChain(t, pool)
	rec := &statementTx{}
	v := snapshotOn(t, pool, func(tx pgx.Tx) pgx.Tx { rec.Tx = tx; return rec }, 300)
	q := query{family: "transfers", aggregate: true, consistency: pb.Consistency_CONSISTENCY_SNAPSHOT, pinned: []int64{12, 40}}
	_, _, err := v.scan(q, true)
	require.NoError(t, err)
	require.Len(t, rec.sql, 1)
	require.Contains(t, rec.sql[0], "FROM (SELECT r.* FROM token_transfers r WHERE")
}
