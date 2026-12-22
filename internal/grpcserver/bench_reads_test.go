package grpcserver

// BenchmarkReadPaths times the reads consumers make, V1 and V2 side by side,
// through the production gRPC server over loopback, against a database seeded
// by internal/db TestReadBenchSeed. It answers one question: does a page get
// slower as the history grows? Seed scale points into the same database and
// rerun; a read whose latency tracks the scale is a defect, not a tuning knob.
//
//	READ_BENCH_DATABASE_URL=postgres://… go test ./internal/grpcserver \
//	  -run '^$' -bench ReadPaths -benchtime 200x
//
// Each sub-benchmark reports p50 and p99 of single calls (the default ns/op is
// their mean) and fails if the call returns no rows: a read that matched
// nothing measures nothing.
import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	indexerv1 "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v1"
	indexerv2 "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
	"github.com/gateway-fm/chain-indexer/internal/db"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Mirrors of the seed's layout (internal/db/bench_reads_seed_test.go).
const (
	rbTxsPerBlock = 3
	rbHotEOA      = 7
)

func rbEOA(j int64) string      { return fmt.Sprintf("0x%040x", j) }
func rbContract(c int64) string { return fmt.Sprintf("0xcc%038x", c) }
func rbTxHash(i int64) string {
	a := md5.Sum([]byte(fmt.Sprintf("t%d", i)))
	b := md5.Sum([]byte(fmt.Sprintf("u%d", i)))
	return "0x" + hex.EncodeToString(a[:]) + hex.EncodeToString(b[:])
}
func rbBytes(s string) []byte {
	b, err := hex.DecodeString(strings.TrimPrefix(s, "0x"))
	if err != nil {
		panic(err)
	}
	return b
}
func rbTopic(address string) []byte { return append(make([]byte, 12), rbBytes(address)...) }

func BenchmarkReadPaths(b *testing.B) {
	dsn := os.Getenv("READ_BENCH_DATABASE_URL")
	if dsn == "" {
		b.Skip("READ_BENCH_DATABASE_URL is not set")
	}
	ctx := context.Background()
	database, err := db.New(dsn)
	if err != nil {
		b.Fatal(err)
	}
	defer database.Close()
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	addr := probe.Addr().String()
	_ = probe.Close()
	srv, err := New(Config{ListenAddr: addr, OPStackEnabled: true, DatasetReady: func() bool { return true }}, database)
	if err != nil {
		b.Fatal(err)
	}
	serveCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() { _ = srv.Serve(serveCtx) }()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16<<20), grpc.WaitForReady(true)))
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Close()
	v1 := indexerv1.NewIndexerServiceClient(conn)
	v2 := indexerv2.NewIndexerServiceClient(conn)

	view, err := v2.GetChainView(ctx, &indexerv2.GetChainViewRequest{})
	if err != nil {
		b.Fatal(err)
	}
	head := view.GetSafeHead().GetBlockNumber()
	headTS := view.GetSafeHeadTimestamp()
	runFloor := view.GetPage().GetRunFloorBlock()
	floor := max(view.GetPage().GetHistoryFromBlock(), runFloor)
	read := &indexerv2.ReadContext{ReadAt: view.GetSafeHead(), ExpectDatasetEpoch: view.GetPage().GetDatasetEpoch(), ExpectedRunFloor: &runFloor}
	mid := head / 2
	b.Logf("head %d, floor %d, mid %d", head, floor, mid)

	midTx := int64(mid-1) * rbTxsPerBlock
	hot, sparse := rbEOA(rbHotEOA), rbEOA(12345)
	set := func(n int) *indexerv2.AddressSet {
		s := &indexerv2.AddressSet{}
		for j := 0; j < n; j++ {
			s.Addresses = append(s.Addresses, rbBytes(rbEOA(int64(j*7+100))))
		}
		sortBytes(s.Addresses)
		return s
	}
	hashSet := func(n int, stride int64) *indexerv2.HashSet {
		s := &indexerv2.HashSet{}
		for j := int64(0); j < int64(n); j++ {
			s.Hashes = append(s.Hashes, rbBytes(rbTxHash(midTx-j*stride)))
		}
		sortBytes(s.Hashes)
		return s
	}
	// n transactions carrying a token transfer (index i with i % 25 == 3),
	// spread evenly over the whole history.
	total := int64(head) * rbTxsPerBlock
	transferTxs := func(n int) *indexerv2.HashSet {
		s := &indexerv2.HashSet{}
		for j := int64(0); j < int64(n); j++ {
			s.Hashes = append(s.Hashes, rbBytes(rbTxHash(j*total/int64(n)/25*25+3)))
		}
		sortBytes(s.Hashes)
		return s
	}
	topics := func(n int) *indexerv2.HashSet {
		s := &indexerv2.HashSet{}
		for j := 0; j < n; j++ {
			s.Hashes = append(s.Hashes, rbTopic(rbEOA(int64(j*7+100))))
		}
		sortBytes(s.Hashes)
		return s
	}
	u64 := func(v uint64) *uint64 { return &v }
	month := func() *indexerv2.TimeRange {
		from := headTS - 30*86400
		from -= from % 86400
		return &indexerv2.TimeRange{FromTimestamp: u64(from), ToTimestamp: u64(headTS - headTS%86400 - 1)}
	}
	day := func(ts uint64) string { return time.Unix(int64(ts), 0).UTC().Format("2006-01-02") }
	deepTx := &indexerv2.Key{Value: &indexerv2.Key_Transaction{Transaction: &indexerv2.TransactionKey{
		BlockNumber: mid, TransactionIndex: 0, Hash: rbBytes(rbTxHash(midTx))}}}

	nonEmpty := func(n int, err error) error {
		if err != nil {
			return err
		}
		if n == 0 {
			return fmt.Errorf("no rows")
		}
		return nil
	}
	cases := []struct {
		name string
		call func(context.Context) error
	}{
		// V1.
		{"v1/feed-first", func(c context.Context) error {
			r, e := v1.ListTransactions(c, &indexerv1.ListTransactionsRequest{Page: &indexerv1.PageRequest{PageSize: 25}})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		{"v1/feed-mid", func(c context.Context) error {
			r, e := v1.ListTransactions(c, &indexerv1.ListTransactionsRequest{Page: &indexerv1.PageRequest{PageSize: 25}, BlockRange: &indexerv1.BlockRange{ToBlock: mid}})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		{"v1/address-hot-first", func(c context.Context) error {
			r, e := v1.ListTransactions(c, &indexerv1.ListTransactionsRequest{Page: &indexerv1.PageRequest{PageSize: 25},
				Filter: &indexerv1.ListTransactionsRequest_ByAddress{ByAddress: &indexerv1.ListTransactionsRequest_AddressFilter{Address: hot}}})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		{"v1/address-hot-mid", func(c context.Context) error {
			r, e := v1.ListTransactions(c, &indexerv1.ListTransactionsRequest{Page: &indexerv1.PageRequest{PageSize: 25}, BlockRange: &indexerv1.BlockRange{ToBlock: mid},
				Filter: &indexerv1.ListTransactionsRequest_ByAddress{ByAddress: &indexerv1.ListTransactionsRequest_AddressFilter{Address: hot}}})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		{"v1/address-sparse-first", func(c context.Context) error {
			r, e := v1.ListTransactions(c, &indexerv1.ListTransactionsRequest{Page: &indexerv1.PageRequest{PageSize: 25},
				Filter: &indexerv1.ListTransactionsRequest_ByAddress{ByAddress: &indexerv1.ListTransactionsRequest_AddressFilter{Address: sparse}}})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		{"v1/tx-by-hash", func(c context.Context) error {
			r, e := v1.GetTransaction(c, &indexerv1.GetTransactionRequest{Hash: rbTxHash(midTx)})
			return nonEmpty(len(r.GetHash()), e)
		}},
		{"v1/transfers-hot-address", func(c context.Context) error {
			r, e := v1.ListTokenTransfers(c, &indexerv1.ListTokenTransfersRequest{Page: &indexerv1.PageRequest{PageSize: 25}, ByAddress: hot})
			return nonEmpty(len(r.GetTransfers()), e)
		}},
		{"v1/chain-stats", func(c context.Context) error {
			r, e := v1.GetChainStats(c, &indexerv1.Empty{})
			return nonEmpty(int(r.GetTotalTransactions()), e)
		}},
		{"v1/tx-history-30d-day", func(c context.Context) error {
			tr := month()
			r, e := v1.GetTransactionHistory(c, &indexerv1.GetTransactionHistoryRequest{Bucket: indexerv1.TimeBucket_TIME_BUCKET_DAY,
				Range: &indexerv1.TimeRange{Start: timestamppb.New(time.Unix(int64(*tr.FromTimestamp), 0)), End: timestamppb.New(time.Unix(int64(*tr.ToTimestamp)+1, 0))}})
			return nonEmpty(len(r.GetBuckets()), e)
		}},
		{"v1/tx-history-7d-hour", func(c context.Context) error {
			r, e := v1.GetTransactionHistory(c, &indexerv1.GetTransactionHistoryRequest{Bucket: indexerv1.TimeBucket_TIME_BUCKET_HOUR})
			return nonEmpty(len(r.GetBuckets()), e)
		}},
		{"v1/gas-prices", func(c context.Context) error {
			r, e := v1.GetGasPrices(c, &indexerv1.GetGasPricesRequest{})
			return nonEmpty(len(r.GetNormal().GetValue()), e)
		}},
		{"v1/daily-stats-30d", func(c context.Context) error {
			r, e := v1.GetDailyStats(c, &indexerv1.GetDailyStatsRequest{FromDate: day(headTS - 30*86400), ToDate: day(headTS)})
			return nonEmpty(len(r.GetDays()), e)
		}},

		// V2: the fixed per-request cost first.
		{"v2/chain-view", func(c context.Context) error {
			r, e := v2.GetChainView(c, &indexerv2.GetChainViewRequest{})
			return nonEmpty(int(r.GetLatestIndexed()), e)
		}},
		{"v2/feed-first", func(c context.Context) error {
			r, e := v2.ListTransactions(c, &indexerv2.ListTransactionsRequest{})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		{"v2/feed-mid-cursor", func(c context.Context) error {
			r, e := v2.ListTransactions(c, &indexerv2.ListTransactionsRequest{Read: read, Page: &indexerv2.PageRequest{StartAfter: deepTx}})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		{"v2/address-hot-first", func(c context.Context) error {
			r, e := v2.ListTransactions(c, &indexerv2.ListTransactionsRequest{Filter: &indexerv2.TransactionFilter{AnyParty: &indexerv2.AddressSet{Addresses: [][]byte{rbBytes(hot)}}}})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		{"v2/address-hot-mid-cursor", func(c context.Context) error {
			r, e := v2.ListTransactions(c, &indexerv2.ListTransactionsRequest{Read: read, Page: &indexerv2.PageRequest{StartAfter: deepTx},
				Filter: &indexerv2.TransactionFilter{AnyParty: &indexerv2.AddressSet{Addresses: [][]byte{rbBytes(hot)}}}})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		{"v2/address-sparse-first", func(c context.Context) error {
			r, e := v2.ListTransactions(c, &indexerv2.ListTransactionsRequest{Filter: &indexerv2.TransactionFilter{AnyParty: &indexerv2.AddressSet{Addresses: [][]byte{rbBytes(sparse)}}}})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		{"v2/tx-by-hash", func(c context.Context) error {
			r, e := v2.GetTransaction(c, &indexerv2.GetTransactionRequest{Hash: rbBytes(rbTxHash(midTx))})
			return nonEmpty(len(r.GetTransaction().GetKey().GetHash()), e)
		}},
		{"v2/batch-get-25", func(c context.Context) error {
			r, e := v2.BatchGetTransactions(c, &indexerv2.BatchGetTransactionsRequest{Hashes: hashSet(25, 1).Hashes})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
	}
	for _, n := range []int{10, 100, 1000} {
		n := n
		match := func() *indexerv2.TransactionFilter {
			s := set(n)
			return &indexerv2.TransactionFilter{BlockRange: &indexerv2.BlockRange{FromBlock: u64(floor)},
				MatchAny: &indexerv2.TransactionMatchAny{From: s, To: s, TransactionHashes: hashSet(10, 997)}}
		}()
		cases = append(cases,
			struct {
				name string
				call func(context.Context) error
			}{fmt.Sprintf("v2/match-any-list-%d", n), func(c context.Context) error {
				r, e := v2.ListTransactions(c, &indexerv2.ListTransactionsRequest{Filter: match})
				return nonEmpty(len(r.GetTransactions()), e)
			}},
			struct {
				name string
				call func(context.Context) error
			}{fmt.Sprintf("v2/match-any-count-%d", n), func(c context.Context) error {
				r, e := v2.CountTransactions(c, &indexerv2.CountTransactionsRequest{Filter: match})
				return nonEmpty(int(r.GetCount()), e)
			}},
		)
	}
	for _, n := range []int{10, 100, 1000, 4096} {
		hashes := transferTxs(n)
		cases = append(cases,
			struct {
				name string
				call func(context.Context) error
			}{fmt.Sprintf("v2/logs-tx-hashes-list-%d", n), func(c context.Context) error {
				r, e := v2.ListLogs(c, &indexerv2.ListLogsRequest{Filter: &indexerv2.LogFilter{TransactionHashes: hashes}})
				return nonEmpty(len(r.GetLogs()), e)
			}},
			struct {
				name string
				call func(context.Context) error
			}{fmt.Sprintf("v2/logs-tx-hashes-count-%d", n), func(c context.Context) error {
				r, e := v2.CountLogs(c, &indexerv2.CountLogsRequest{Filter: &indexerv2.LogFilter{BlockRange: &indexerv2.BlockRange{FromBlock: u64(floor)}, TransactionHashes: hashes}})
				return nonEmpty(int(r.GetCount()), e)
			}},
		)
	}
	history := func(tr *indexerv2.TimeRange, bucket indexerv2.TimeBucket, f *indexerv2.TransactionFilter) func(context.Context) error {
		return func(c context.Context) error {
			r, e := v2.GetTransactionHistory(c, &indexerv2.GetTransactionHistoryRequest{TimeRange: tr, Bucket: bucket, Filter: f})
			return nonEmpty(len(r.GetBuckets()), e)
		}
	}
	week := func() *indexerv2.TimeRange {
		to := headTS - headTS%3600 - 1
		return &indexerv2.TimeRange{FromTimestamp: u64(to + 1 - 7*86400), ToTimestamp: u64(to)}
	}
	matchSet := func(n int) *indexerv2.TransactionFilter {
		return &indexerv2.TransactionFilter{MatchAny: &indexerv2.TransactionMatchAny{From: set(n), To: set(n)}}
	}
	// The hot address sends a quarter of the transfer transactions, so its
	// Transfer topic1 matches some of any transfer hash set.
	hotTopics := func(n int) *indexerv2.HashSet {
		s := topics(n - 1)
		s.Hashes = append(s.Hashes, rbTopic(hot))
		sortBytes(s.Hashes)
		return s
	}
	// The OP deposits of L1 transaction k carry index i = 2000k + 17.
	l1Hash := func(k int64) []byte {
		a := md5.Sum([]byte(fmt.Sprintf("l1%d", k)))
		b := md5.Sum([]byte(fmt.Sprintf("m1%d", k)))
		return append(a[:], b[:]...)
	}
	cases = append(cases, []struct {
		name string
		call func(context.Context) error
	}{
		{"v2/transfers-hot-any-party", func(c context.Context) error {
			r, e := v2.ListTokenTransfers(c, &indexerv2.ListTokenTransfersRequest{Filter: &indexerv2.TransferFilter{AnyParty: &indexerv2.AddressSet{Addresses: [][]byte{rbBytes(hot)}}}})
			return nonEmpty(len(r.GetTransfers()), e)
		}},
		{"v2/logs-any-topic-tx-hashes-100", func(c context.Context) error {
			r, e := v2.ListLogs(c, &indexerv2.ListLogsRequest{Filter: &indexerv2.LogFilter{AnyIndexedTopic: hotTopics(100), TransactionHashes: transferTxs(100)}})
			return nonEmpty(len(r.GetLogs()), e)
		}},
		{"v2/logs-any-topic-1000-blocks", func(c context.Context) error {
			r, e := v2.ListLogs(c, &indexerv2.ListLogsRequest{Filter: &indexerv2.LogFilter{AnyIndexedTopic: hotTopics(100), BlockRange: &indexerv2.BlockRange{FromBlock: u64(head - 999), ToBlock: u64(head)}}})
			return nonEmpty(len(r.GetLogs()), e)
		}},
		{"v2/op-deposits-by-l1-hash", func(c context.Context) error {
			r, e := v2.ListOPDeposits(c, &indexerv2.ListOPDepositsRequest{L1TransactionHash: l1Hash(midTx / 2000)})
			return nonEmpty(len(r.GetDeposits()), e)
		}},
		{"v2/history-30d-day", history(month(), indexerv2.TimeBucket_TIME_BUCKET_DAY, nil)},
		{"v2/history-7d-hour", history(week(), indexerv2.TimeBucket_TIME_BUCKET_HOUR, nil)},
		{"v2/history-30d-day-filter-100", history(month(), indexerv2.TimeBucket_TIME_BUCKET_DAY, matchSet(100))},
		{"v2/history-30d-day-filter-1000", history(month(), indexerv2.TimeBucket_TIME_BUCKET_DAY, matchSet(1000))},
		{"v2/chain-stats", func(c context.Context) error {
			r, e := v2.GetChainStats(c, &indexerv2.GetChainStatsRequest{})
			return nonEmpty(int(r.GetTotalTransactions()), e)
		}},
		{"v2/gas-prices", func(c context.Context) error {
			r, e := v2.GetGasPrices(c, &indexerv2.GetGasPricesRequest{})
			return nonEmpty(int(r.GetSampledPrices()), e)
		}},
		{"v2/daily-stats-30d", func(c context.Context) error {
			r, e := v2.GetDailyStats(c, &indexerv2.GetDailyStatsRequest{FromDate: day(headTS - 30*86400), ToDate: day(headTS)})
			return nonEmpty(len(r.GetDays()), e)
		}},
		{"v2/op-deposits", func(c context.Context) error {
			r, e := v2.ListOPDeposits(c, &indexerv2.ListOPDepositsRequest{})
			return nonEmpty(len(r.GetDeposits()), e)
		}},
		{"v2/token-inventory", func(c context.Context) error {
			r, e := v2.ListTokenInventory(c, &indexerv2.ListTokenInventoryRequest{TokenAddress: rbBytes(rbContract(5))})
			return nonEmpty(len(r.GetItems()), e)
		}},
		{"v2/batch-count-current", func(c context.Context) error {
			r, e := v2.BatchCountCurrent(c, &indexerv2.BatchCountCurrentRequest{Selectors: []*indexerv2.CurrentCountSelector{
				{Value: &indexerv2.CurrentCountSelector_Addresses{Addresses: &indexerv2.CurrentAddresses{Addresses: set(100)}}},
				{Value: &indexerv2.CurrentCountSelector_Holders{Holders: &indexerv2.CurrentHolders{TokenAddress: rbBytes(rbContract(0)), Addresses: set(100)}}},
			}})
			return nonEmpty(len(r.GetCounts()), e)
		}},
	}...)

	// Reads not anchored at the head: a block range that ends below it or
	// starts above the lowest block, and a read_at the chain has moved past,
	// as every later page of a paged read gets. Their block bounds must prune
	// the partitions on both sides.
	readAtBlock := func(n uint64) *indexerv2.ReadContext {
		r, e := v2.ListBlocks(ctx, &indexerv2.ListBlocksRequest{BlockRange: &indexerv2.BlockRange{FromBlock: u64(n), ToBlock: u64(n)}})
		if e != nil || len(r.GetBlocks()) != 1 {
			b.Fatalf("block %d: %v", n, e)
		}
		return &indexerv2.ReadContext{ReadAt: &indexerv2.ReadAt{BlockNumber: n, BlockHash: r.GetBlocks()[0].GetHash()}}
	}
	behind := readAtBlock(head - 40000)
	transferTx := midTx/25*25 + 3 // carries a log and a token transfer
	transferBlock := uint64(transferTx/rbTxsPerBlock) + 1
	// A build whose past ranges time out fails this lookup; only the read
	// that needs it fails then, not the whole benchmark.
	internals, internalsErr := v2.ListInternalTransactions(ctx, &indexerv2.ListInternalTransactionsRequest{Filter: &indexerv2.InternalFilter{BlockRange: &indexerv2.BlockRange{FromBlock: u64(mid), ToBlock: u64(mid + 10)}}})
	var internalTx []byte
	if internalsErr == nil && len(internals.GetInternalTransactions()) > 0 {
		internalTx = internals.GetInternalTransactions()[0].GetKey().GetTransactionHash()
	} else if internalsErr == nil {
		internalsErr = fmt.Errorf("no internal calls near block %d", mid)
	}
	oldDay := func() *indexerv2.TimeRange {
		from := headTS - 6*86400
		from -= from % 86400
		return &indexerv2.TimeRange{FromTimestamp: u64(from), ToTimestamp: u64(from + 86400 - 1)}
	}
	hotParty := &indexerv2.AddressSet{Addresses: [][]byte{rbBytes(hot)}}
	cases = append(cases, []struct {
		name string
		call func(context.Context) error
	}{
		{"v2/past-logs-address-asc-from-recent", func(c context.Context) error {
			r, e := v2.ListLogs(c, &indexerv2.ListLogsRequest{Page: &indexerv2.PageRequest{Order: indexerv2.Order_ORDER_ASCENDING},
				Filter: &indexerv2.LogFilter{Addresses: &indexerv2.AddressSet{Addresses: [][]byte{rbBytes(rbContract(1))}}, BlockRange: &indexerv2.BlockRange{FromBlock: u64(head - 300)}}})
			return nonEmpty(len(r.GetLogs()), e)
		}},
		{"v2/past-feed-asc-from-recent", func(c context.Context) error {
			r, e := v2.ListTransactions(c, &indexerv2.ListTransactionsRequest{Page: &indexerv2.PageRequest{Order: indexerv2.Order_ORDER_ASCENDING},
				Filter: &indexerv2.TransactionFilter{BlockRange: &indexerv2.BlockRange{FromBlock: u64(head - 100)}}})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		{"v2/past-logs-any-topic-1000-blocks", func(c context.Context) error {
			r, e := v2.ListLogs(c, &indexerv2.ListLogsRequest{Filter: &indexerv2.LogFilter{AnyIndexedTopic: hotTopics(100), BlockRange: &indexerv2.BlockRange{FromBlock: u64(mid), ToBlock: u64(mid + 999)}}})
			return nonEmpty(len(r.GetLogs()), e)
		}},
		{"v2/past-count-transfers-one-block", func(c context.Context) error {
			r, e := v2.CountTokenTransfers(c, &indexerv2.CountTokenTransfersRequest{Filter: &indexerv2.TransferFilter{BlockNumber: u64(transferBlock)}})
			return nonEmpty(int(r.GetCount()), e)
		}},
		{"v2/past-blocks-range", func(c context.Context) error {
			r, e := v2.ListBlocks(c, &indexerv2.ListBlocksRequest{BlockRange: &indexerv2.BlockRange{FromBlock: u64(mid), ToBlock: u64(mid + 100)}})
			return nonEmpty(len(r.GetBlocks()), e)
		}},
		{"v2/past-count-tx-range", func(c context.Context) error {
			r, e := v2.CountTransactions(c, &indexerv2.CountTransactionsRequest{Filter: &indexerv2.TransactionFilter{BlockRange: &indexerv2.BlockRange{FromBlock: u64(mid), ToBlock: u64(mid + 999)}}})
			return nonEmpty(int(r.GetCount()), e)
		}},
		{"v2/past-count-transfers-hot-range", func(c context.Context) error {
			r, e := v2.CountTokenTransfers(c, &indexerv2.CountTokenTransfersRequest{Filter: &indexerv2.TransferFilter{AnyParty: hotParty, BlockRange: &indexerv2.BlockRange{FromBlock: u64(mid), ToBlock: u64(mid + 99999)}}})
			return nonEmpty(int(r.GetCount()), e)
		}},
		{"v2/past-history-day-any-party", history(oldDay(), indexerv2.TimeBucket_TIME_BUCKET_DAY, &indexerv2.TransactionFilter{AnyParty: hotParty})},
		{"v2/past-logs-one-tx", func(c context.Context) error {
			r, e := v2.ListLogs(c, &indexerv2.ListLogsRequest{Filter: &indexerv2.LogFilter{TransactionHash: rbBytes(rbTxHash(transferTx))}})
			return nonEmpty(len(r.GetLogs()), e)
		}},
		{"v2/past-internals-one-tx", func(c context.Context) error {
			if internalsErr != nil {
				return internalsErr
			}
			r, e := v2.ListInternalTransactions(c, &indexerv2.ListInternalTransactionsRequest{Filter: &indexerv2.InternalFilter{TransactionHash: internalTx}})
			return nonEmpty(len(r.GetInternalTransactions()), e)
		}},
		{"v2/past-feed-read-at-behind", func(c context.Context) error {
			r, e := v2.ListTransactions(c, &indexerv2.ListTransactionsRequest{Read: behind})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		// A small address set on a chain whose creations (1% of transactions)
		// far outnumber its rows: any_party also admits every creation.
		{"v2/address-small-set-with-creations", func(c context.Context) error {
			r, e := v2.ListTransactions(c, &indexerv2.ListTransactionsRequest{Filter: &indexerv2.TransactionFilter{AnyParty: set(3)}})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		{"v2/past-match-any-list-100-to-mid", func(c context.Context) error {
			f := &indexerv2.TransactionFilter{BlockRange: &indexerv2.BlockRange{FromBlock: u64(floor), ToBlock: u64(mid)},
				MatchAny: &indexerv2.TransactionMatchAny{From: set(100), To: set(100), TransactionHashes: hashSet(10, 997)}}
			r, e := v2.ListTransactions(c, &indexerv2.ListTransactionsRequest{Filter: f})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		{"v2/past-any-party-40-range", func(c context.Context) error {
			r, e := v2.ListTransactions(c, &indexerv2.ListTransactionsRequest{Filter: &indexerv2.TransactionFilter{AnyParty: set(40),
				BlockRange: &indexerv2.BlockRange{FromBlock: u64(mid / 2), ToBlock: u64(head - 40000)}}})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
		{"v2/past-count-any-party-hot-range", func(c context.Context) error {
			r, e := v2.CountTransactions(c, &indexerv2.CountTransactionsRequest{Filter: &indexerv2.TransactionFilter{AnyParty: hotParty,
				BlockRange: &indexerv2.BlockRange{FromBlock: u64(mid), ToBlock: u64(mid + 99999)}}})
			return nonEmpty(int(r.GetCount()), e)
		}},
		{"v2/past-address-hot-read-at-behind", func(c context.Context) error {
			r, e := v2.ListTransactions(c, &indexerv2.ListTransactionsRequest{Read: behind, Filter: &indexerv2.TransactionFilter{AnyParty: hotParty}})
			return nonEmpty(len(r.GetTransactions()), e)
		}},
	}...)

	only := os.Getenv("READ_BENCH_ONLY")
	for _, c := range cases {
		c := c
		if only != "" && !strings.Contains(c.name, only) {
			continue
		}
		b.Run(c.name, func(b *testing.B) {
			// Warm up: prepared statements, plan caches and the page cache.
			for i := 0; i < 5; i++ {
				if err := c.call(ctx); err != nil {
					b.Fatal(err)
				}
			}
			lat := make([]time.Duration, 0, b.N)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				start := time.Now()
				if err := c.call(ctx); err != nil {
					b.Fatal(err)
				}
				lat = append(lat, time.Since(start))
			}
			b.StopTimer()
			sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
			b.ReportMetric(float64(lat[len(lat)*50/100].Microseconds())/1000, "p50-ms")
			b.ReportMetric(float64(lat[(len(lat)-1)*99/100].Microseconds())/1000, "p99-ms")
		})
	}
}

func sortBytes(s [][]byte) {
	sort.Slice(s, func(i, j int) bool { return string(s[i]) < string(s[j]) })
}
