package grpcserver

// Contract tests for the V2 reads that replace the remaining V1-only RPCs
// (RD-1720) and the log participant filter (RD-1365). Like TestV2Contract they
// run the production server against a real migrated PostgreSQL container.
import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	indexerv2 "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
	v2svc "github.com/gateway-fm/chain-indexer/internal/indexerv2"
	"github.com/gateway-fm/chain-indexer/internal/nodelookup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
)

// v2Topic left-pads a 20-byte address to a 32-byte indexed topic.
func v2Topic(hexAddress string) []byte { return append(make([]byte, 12), v2Address(hexAddress)...) }

// v2TxHash is the seeded transaction hash of block n (seedChain).
func v2TxHash(n uint64) []byte { return v2Hash(0x1000 + n) }

// historyBase is an hour boundary: 2023-11-14 22:00 UTC.
const historyBase = 1_699_999_200

func TestV2Superset(t *testing.T) {
	h := newTestHarness(t)
	defer h.cleanup()
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	_ = probe.Close()
	var ready atomic.Bool
	ready.Store(true)
	srv, err := New(Config{ListenAddr: addr, DatasetReady: ready.Load, NodeLookup: nodelookup.New(archiveNode{}, nodelookup.Config{})}, h.db)
	if err != nil {
		t.Fatal(err)
	}
	serverCtx, stop := context.WithCancel(context.Background())
	defer stop()
	go func() { _ = srv.Serve(serverCtx) }()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16<<20), grpc.WaitForReady(true)))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := indexerv2.NewIndexerServiceClient(conn)
	exec := func(ctx context.Context, t *testing.T, sql string, args ...any) {
		t.Helper()
		if _, e := h.pool.Exec(ctx, sql, args...); e != nil {
			t.Fatal(e)
		}
	}
	reset := func(t *testing.T) context.Context {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		t.Cleanup(cancel)
		exec(ctx, t, `TRUNCATE blocks, transactions, logs, token_transfers, internal_transactions, balances, contracts, tokens, address_stats, token_balances_current, missing_block_ranges, op_deposits, nft_tokens, daily_stats, stats_backfill;
 UPDATE prune_state SET pruned_through=0, pruned_through_ts=0;
 UPDATE indexer_dataset_metadata SET chain_id='31337',genesis_hash=decode(repeat('00',32),'hex') WHERE id=1`)
		seedChain(ctx, t, h.pool)
		exec(ctx, t, `INSERT INTO blocks(number,hash,parent_hash,timestamp,gas_used,gas_limit,transaction_count) VALUES(0,'0x'||repeat('00',32),'0x'||repeat('00',32),1700000000,0,30000000,0)`)
		h.db.HiddenTxTypes = nil
		ready.Store(true)
		return ctx
	}
	// hourly moves block n to historyBase+n hours, block 3 into block 2's hour.
	hourly := func(ctx context.Context, t *testing.T) {
		t.Helper()
		exec(ctx, t, `UPDATE blocks SET timestamp=$1+number*3600 WHERE number<>3`, historyBase)
		exec(ctx, t, `UPDATE blocks SET timestamp=$1+2*3600+60 WHERE number=3`, historyBase)
		exec(ctx, t, `UPDATE transactions t SET block_timestamp=b.timestamp FROM blocks b WHERE b.number=t.block_number`)
		// A second transaction in block 4 that neither 0xaaa..1 nor 0xbbb..2
		// takes part in: sender and party filters must leave it out.
		exec(ctx, t, `INSERT INTO transactions (hash,block_number,block_timestamp,tx_index,from_address,to_address,value,gas_used,gas_price,nonce,tx_type,input_data,status)
 VALUES ('0x'||lpad('4444',64,'0'),4,$1+4*3600,1,'0xccc0000000000000000000000000000000000003','0xddd0000000000000000000000000000000000004',1,21000,1,0,0,'0x',1)`, historyBase)
		exec(ctx, t, `UPDATE blocks SET transaction_count=2 WHERE number=4`)
	}

	t.Run("log_filter_transaction_hash_set_and_any_indexed_topic", func(t *testing.T) {
		ctx := reset(t)
		a, b := "aaa0000000000000000000000000000000000001", "ccc0000000000000000000000000000000000003"
		event := "0x" + hex.EncodeToString(v2Hash(0xe1))
		ta, tb := "0x"+hex.EncodeToString(v2Topic(a)), "0x"+hex.EncodeToString(v2Topic(b))
		exec(ctx, t, `INSERT INTO logs(tx_hash,log_index,address,topic0,topic1,topic2,topic3,data,block_number) VALUES
 ($1,0,'0xddd0000000000000000000000000000000000004',$5,$6,NULL,NULL,'0x',1),
 ($2,0,'0xddd0000000000000000000000000000000000004',$5,NULL,$6,NULL,'0x',2),
 ($3,0,'0xddd0000000000000000000000000000000000004',$5,NULL,NULL,$7,'0x',3),
 ($4,0,'0xddd0000000000000000000000000000000000004',$5,$6,NULL,NULL,'0x',4)`,
			"0x"+hex.EncodeToString(v2TxHash(1)), "0x"+hex.EncodeToString(v2TxHash(2)), "0x"+hex.EncodeToString(v2TxHash(3)), "0x"+hex.EncodeToString(v2TxHash(4)), event, ta, tb)
		filter := &indexerv2.LogFilter{
			TransactionHashes: &indexerv2.HashSet{Hashes: [][]byte{v2TxHash(1), v2TxHash(2), v2TxHash(3)}},
			AnyIndexedTopic:   &indexerv2.HashSet{Hashes: [][]byte{v2Topic(a)}},
		}
		p, e := client.ListLogs(ctx, &indexerv2.ListLogsRequest{Filter: filter})
		if e != nil {
			t.Fatal(e)
		}
		var blocks []uint64
		for _, l := range p.GetLogs() {
			blocks = append(blocks, l.GetKey().GetBlockNumber())
		}
		if !reflect.DeepEqual(blocks, []uint64{2, 1}) {
			t.Fatalf("logs in blocks %v, want [2 1]: topic1 and topic2 match, topic3 of another address and a hash outside the set do not", blocks)
		}
		c, e := client.CountLogs(ctx, &indexerv2.CountLogsRequest{Filter: filter})
		if e != nil || c.GetCount() != 2 {
			t.Fatalf("CountLogs=%d err=%v, want 2", c.GetCount(), e)
		}
		// topic3 counts as an indexed argument too, here over a bounded range.
		bounded := &indexerv2.BlockRange{FromBlock: ptrV2(uint64(1)), ToBlock: ptrV2(uint64(5))}
		c, e = client.CountLogs(ctx, &indexerv2.CountLogsRequest{Filter: &indexerv2.LogFilter{AnyIndexedTopic: &indexerv2.HashSet{Hashes: [][]byte{v2Topic(b)}}, BlockRange: bounded}})
		if e != nil || c.GetCount() != 1 {
			t.Fatalf("topic3 CountLogs=%d err=%v, want 1", c.GetCount(), e)
		}
		// topic1-3 have no index: alone, or over an unbounded or wide range,
		// the filter is refused rather than scanning the whole log history.
		for name, f := range map[string]*indexerv2.LogFilter{
			"alone":            {AnyIndexedTopic: &indexerv2.HashSet{Hashes: [][]byte{v2Topic(a)}}},
			"open block range": {AnyIndexedTopic: &indexerv2.HashSet{Hashes: [][]byte{v2Topic(a)}}, BlockRange: &indexerv2.BlockRange{FromBlock: ptrV2(uint64(1))}},
			"wide block range": {AnyIndexedTopic: &indexerv2.HashSet{Hashes: [][]byte{v2Topic(a)}}, BlockRange: &indexerv2.BlockRange{FromBlock: ptrV2(uint64(1)), ToBlock: ptrV2(uint64(1_000_000))}},
		} {
			_, e := client.CountLogs(ctx, &indexerv2.CountLogsRequest{Filter: f})
			v2RequireReason(t, e, codes.InvalidArgument, "INVALID_FILTER")
			_, e = client.ListLogs(ctx, &indexerv2.ListLogsRequest{Filter: f})
			if e == nil {
				t.Fatalf("ListLogs accepted any_indexed_topic %s", name)
			}
		}
		// One transaction hash or one block is a narrow enough selector too.
		for name, c := range map[string]struct {
			f    *indexerv2.LogFilter
			want []uint64
		}{
			"transaction_hash":            {&indexerv2.LogFilter{TransactionHash: v2TxHash(2), AnyIndexedTopic: &indexerv2.HashSet{Hashes: [][]byte{v2Topic(a)}}}, []uint64{2}},
			"transaction_hash, no match":  {&indexerv2.LogFilter{TransactionHash: v2TxHash(3), AnyIndexedTopic: &indexerv2.HashSet{Hashes: [][]byte{v2Topic(a)}}}, nil},
			"unknown transaction_hash":    {&indexerv2.LogFilter{TransactionHash: v2Hash(0xdead), AnyIndexedTopic: &indexerv2.HashSet{Hashes: [][]byte{v2Topic(a)}}}, nil},
			"block_number":                {&indexerv2.LogFilter{BlockNumber: ptrV2(uint64(4)), AnyIndexedTopic: &indexerv2.HashSet{Hashes: [][]byte{v2Topic(a)}}}, []uint64{4}},
			"block_number, topic3":        {&indexerv2.LogFilter{BlockNumber: ptrV2(uint64(3)), AnyIndexedTopic: &indexerv2.HashSet{Hashes: [][]byte{v2Topic(b)}}}, []uint64{3}},
			"block_number, no match":      {&indexerv2.LogFilter{BlockNumber: ptrV2(uint64(3)), AnyIndexedTopic: &indexerv2.HashSet{Hashes: [][]byte{v2Topic(a)}}}, nil},
			"transaction_hash, its block": {&indexerv2.LogFilter{TransactionHash: v2TxHash(4), BlockNumber: ptrV2(uint64(4)), AnyIndexedTopic: &indexerv2.HashSet{Hashes: [][]byte{v2Topic(a)}}}, []uint64{4}},
		} {
			p, e := client.ListLogs(ctx, &indexerv2.ListLogsRequest{Filter: c.f})
			if e != nil {
				t.Fatalf("%s: %v", name, e)
			}
			var got []uint64
			for _, l := range p.GetLogs() {
				got = append(got, l.GetKey().GetBlockNumber())
			}
			if !reflect.DeepEqual(got, c.want) || p.GetPage().GetEndedAt() != indexerv2.EndedAt_ENDED_AT_END_OF_RANGE {
				t.Fatalf("%s: logs in blocks %v (ended %v), want %v", name, got, p.GetPage().GetEndedAt(), c.want)
			}
			n, e := client.CountLogs(ctx, &indexerv2.CountLogsRequest{Filter: c.f})
			if e != nil || n.GetCount() != uint64(len(c.want)) {
				t.Fatalf("%s: CountLogs=%d err=%v, want %d", name, n.GetCount(), e, len(c.want))
			}
		}
		for name, f := range map[string]*indexerv2.LogFilter{
			"empty transaction_hashes": {TransactionHashes: &indexerv2.HashSet{}},
			"empty any_indexed_topic":  {AnyIndexedTopic: &indexerv2.HashSet{}, BlockRange: bounded},
			"unknown transaction":      {TransactionHashes: &indexerv2.HashSet{Hashes: [][]byte{v2Hash(0xdead)}}},
		} {
			c, e := client.CountLogs(ctx, &indexerv2.CountLogsRequest{Filter: f})
			if e != nil || c.GetCount() != 0 {
				t.Fatalf("%s: count=%d err=%v, want 0", name, c.GetCount(), e)
			}
		}
		big := &indexerv2.HashSet{}
		for i := 0; i < 4097; i++ {
			big.Hashes = append(big.Hashes, v2Hash(uint64(i)))
		}
		_, e = client.ListLogs(ctx, &indexerv2.ListLogsRequest{Filter: &indexerv2.LogFilter{TransactionHashes: big}})
		v2RequireReason(t, e, codes.InvalidArgument, "FILTER_SET_TOO_LARGE")
		_, e = client.ListLogs(ctx, &indexerv2.ListLogsRequest{Filter: &indexerv2.LogFilter{AnyIndexedTopic: big}})
		v2RequireReason(t, e, codes.InvalidArgument, "FILTER_SET_TOO_LARGE")
		_, e = client.ListLogs(ctx, &indexerv2.ListLogsRequest{Filter: &indexerv2.LogFilter{AnyIndexedTopic: &indexerv2.HashSet{Hashes: [][]byte{v2Address(a)}}}})
		v2RequireReason(t, e, codes.InvalidArgument, "INVALID_FILTER")
	})

	history := func(ctx context.Context, t *testing.T, r *indexerv2.GetTransactionHistoryRequest) map[uint64]uint64 {
		t.Helper()
		p, e := client.GetTransactionHistory(ctx, r)
		if e != nil {
			t.Fatal(e)
		}
		out := map[uint64]uint64{}
		var last uint64
		for i, b := range p.GetBuckets() {
			if i > 0 && b.GetStartTimestamp() <= last {
				t.Fatalf("buckets out of order: %v", p.GetBuckets())
			}
			last = b.GetStartTimestamp()
			out[b.GetStartTimestamp()] = b.GetTransactionCount()
		}
		return out
	}
	window := func(from, to uint64) *indexerv2.TimeRange {
		return &indexerv2.TimeRange{FromTimestamp: &from, ToTimestamp: &to}
	}
	t.Run("transaction_history_buckets", func(t *testing.T) {
		ctx := reset(t)
		hourly(ctx, t)
		hour := func(n uint64) uint64 { return historyBase + n*3600 }
		all := map[uint64]uint64{hour(1): 1, hour(2): 2, hour(3): 0, hour(4): 2, hour(5): 1}
		r := &indexerv2.GetTransactionHistoryRequest{TimeRange: window(hour(1), hour(5)+10), Bucket: indexerv2.TimeBucket_TIME_BUCKET_HOUR}
		if got := history(ctx, t, r); !reflect.DeepEqual(got, all) {
			t.Fatalf("unfiltered hourly %v, want %v", got, all)
		}
		// Both filter paths leave out block 4's 0xccc..3 -> 0xddd..4 transaction:
		// match_any counts in SQL, any_party through the Go-matched row scan.
		want := map[uint64]uint64{hour(1): 1, hour(2): 2, hour(3): 0, hour(4): 1, hour(5): 1}
		fromA := &indexerv2.TransactionFilter{MatchAny: &indexerv2.TransactionMatchAny{From: &indexerv2.AddressSet{Addresses: [][]byte{v2Address("aaa0000000000000000000000000000000000001")}}}}
		r.Filter = fromA
		if got := history(ctx, t, r); !reflect.DeepEqual(got, want) {
			t.Fatalf("match_any hourly %v, want %v", got, want)
		}
		r.Filter = &indexerv2.TransactionFilter{AnyParty: &indexerv2.AddressSet{Addresses: [][]byte{v2Address("bbb0000000000000000000000000000000000002")}}}
		if got := history(ctx, t, r); !reflect.DeepEqual(got, want) {
			t.Fatalf("any_party hourly %v, want %v", got, want)
		}
		r.Filter = &indexerv2.TransactionFilter{AnyParty: &indexerv2.AddressSet{Addresses: [][]byte{v2Address("ccc0000000000000000000000000000000000003")}}}
		if got, w := history(ctx, t, r), (map[uint64]uint64{hour(1): 0, hour(2): 0, hour(3): 0, hour(4): 1, hour(5): 0}); !reflect.DeepEqual(got, w) {
			t.Fatalf("any_party of the other sender %v, want %v", got, w)
		}
		r.Filter = &indexerv2.TransactionFilter{MatchAny: &indexerv2.TransactionMatchAny{TransactionHashes: &indexerv2.HashSet{Hashes: [][]byte{v2TxHash(2)}}}}
		if got, w := history(ctx, t, r), (map[uint64]uint64{hour(1): 0, hour(2): 1, hour(3): 0, hour(4): 0, hour(5): 0}); !reflect.DeepEqual(got, w) {
			t.Fatalf("hash-filtered hourly %v, want %v", got, w)
		}
		// Buckets stop at the anchor's bucket even when the range runs further;
		// the 1000-bucket cap applies to the clipped range.
		r.Filter = nil
		r.TimeRange = window(hour(1), hour(5000))
		if got := history(ctx, t, r); !reflect.DeepEqual(got, all) {
			t.Fatalf("future range %v, want buckets through the anchor only %v", got, all)
		}
		// A window clips the first and last buckets to the requested range.
		r.TimeRange = window(hour(2)+30, hour(4))
		if got, w := history(ctx, t, r), (map[uint64]uint64{hour(2): 1, hour(3): 0, hour(4): 2}); !reflect.DeepEqual(got, w) {
			t.Fatalf("clipped window %v, want %v", got, w)
		}
		// Filtered DAY buckets start at UTC midnight, WEEK buckets on Monday
		// 00:00 UTC, and both are exact snapshot counts.
		r.Filter = fromA
		r.TimeRange = window(hour(1), hour(5))
		r.Bucket = indexerv2.TimeBucket_TIME_BUCKET_DAY
		if got, w := history(ctx, t, r), (map[uint64]uint64{1_699_920_000: 1, 1_700_006_400: 4}); !reflect.DeepEqual(got, w) {
			t.Fatalf("filtered daily %v, want %v", got, w)
		}
		r.Bucket = indexerv2.TimeBucket_TIME_BUCKET_WEEK
		if got, w := history(ctx, t, r), (map[uint64]uint64{1_699_833_600: 5}); !reflect.DeepEqual(got, w) {
			t.Fatalf("filtered weekly %v, want %v", got, w)
		}
		// Unfiltered DAY and WEEK read the stored daily statistics, whole UTC
		// days, CURRENT; no block or transaction scan.
		exec(ctx, t, `INSERT INTO daily_stats(date,total_transactions) VALUES ('2023-11-13',3),('2023-11-14',7),('2023-11-15',9),('2023-11-20',100)`)
		r.Filter = nil
		r.Bucket = indexerv2.TimeBucket_TIME_BUCKET_DAY
		p, e := client.GetTransactionHistory(ctx, r)
		if e != nil || p.GetPage().GetConsistency() != indexerv2.Consistency_CONSISTENCY_CURRENT {
			t.Fatalf("daily stats page %v err=%v", p.GetPage(), e)
		}
		if got, w := history(ctx, t, r), (map[uint64]uint64{1_699_920_000: 7, 1_700_006_400: 9}); !reflect.DeepEqual(got, w) {
			t.Fatalf("unfiltered daily %v, want %v", got, w)
		}
		// The window starts on Tuesday 23:00: WEEK sums the days from that
		// Tuesday, as DAY does, not Monday's 3 before the window.
		r.Bucket = indexerv2.TimeBucket_TIME_BUCKET_WEEK
		if got, w := history(ctx, t, r), (map[uint64]uint64{1_699_833_600: 16}); !reflect.DeepEqual(got, w) {
			t.Fatalf("unfiltered weekly %v, want %v", got, w)
		}
	})
	t.Run("transaction_history_boundaries", func(t *testing.T) {
		ctx := reset(t)
		hourly(ctx, t)
		hour := func(n uint64) uint64 { return historyBase + n*3600 }
		hourBucket := indexerv2.TimeBucket_TIME_BUCKET_HOUR
		for name, r := range map[string]*indexerv2.GetTransactionHistoryRequest{
			"no time range":      {Bucket: hourBucket},
			"open time range":    {Bucket: hourBucket, TimeRange: &indexerv2.TimeRange{FromTimestamp: ptrV2(uint64(hour(1)))}},
			"no bucket":          {TimeRange: window(hour(1), hour(2))},
			"filter block range": {Bucket: hourBucket, TimeRange: window(hour(1), hour(2)), Filter: &indexerv2.TransactionFilter{BlockRange: &indexerv2.BlockRange{FromBlock: ptrV2(uint64(1))}}},
			"filter time range":  {Bucket: hourBucket, TimeRange: window(hour(1), hour(2)), Filter: &indexerv2.TransactionFilter{TimeRange: window(hour(1), hour(2))}},
			"over 1000 buckets":  {Bucket: hourBucket, TimeRange: window(hour(5)-1000*3600, hour(5))},
			"week before monday": {Bucket: indexerv2.TimeBucket_TIME_BUCKET_WEEK, TimeRange: window(0, hour(5))},
		} {
			_, e := client.GetTransactionHistory(ctx, r)
			if e == nil {
				t.Fatalf("%s: accepted", name)
			}
			v2RequireReason(t, e, codes.InvalidArgument, "INVALID_FILTER")
		}
		// Pruned through block 1: a window must start after its timestamp.
		exec(ctx, t, `UPDATE prune_state SET pruned_through=1, pruned_through_ts=$1`, hour(1))
		_, e := client.GetTransactionHistory(ctx, &indexerv2.GetTransactionHistoryRequest{Bucket: hourBucket, TimeRange: window(hour(1), hour(5))})
		v2RequireReason(t, e, codes.OutOfRange, "HISTORY_PRUNED")
		if got, w := history(ctx, t, &indexerv2.GetTransactionHistoryRequest{Bucket: hourBucket, TimeRange: window(hour(1)+1, hour(5))}), (map[uint64]uint64{hour(1): 0, hour(2): 2, hour(3): 0, hour(4): 2, hour(5): 1}); !reflect.DeepEqual(got, w) {
			t.Fatalf("after the prune %v, want %v", got, w)
		}
		// Daily statistics survive pruning: unfiltered DAY answers for pruned
		// days, a filtered DAY over them is refused.
		exec(ctx, t, `INSERT INTO daily_stats(date,total_transactions) VALUES ('2023-11-14',7)`)
		if got, w := history(ctx, t, &indexerv2.GetTransactionHistoryRequest{Bucket: indexerv2.TimeBucket_TIME_BUCKET_DAY, TimeRange: window(hour(1), hour(1))}), (map[uint64]uint64{1_699_920_000: 7}); !reflect.DeepEqual(got, w) {
			t.Fatalf("unfiltered daily over pruned history %v, want %v", got, w)
		}
		_, e = client.GetTransactionHistory(ctx, &indexerv2.GetTransactionHistoryRequest{Bucket: indexerv2.TimeBucket_TIME_BUCKET_DAY, TimeRange: window(hour(1), hour(1)),
			Filter: &indexerv2.TransactionFilter{MatchAny: &indexerv2.TransactionMatchAny{From: &indexerv2.AddressSet{Addresses: [][]byte{v2Address("aaa0000000000000000000000000000000000001")}}}}})
		v2RequireReason(t, e, codes.OutOfRange, "HISTORY_PRUNED")
		view, e := client.GetChainView(ctx, &indexerv2.GetChainViewRequest{})
		if e != nil || view.PrunedThroughTimestamp == nil || *view.PrunedThroughTimestamp != hour(1) {
			t.Fatalf("chain view pruned_through_timestamp=%v err=%v, want %d", view.PrunedThroughTimestamp, e, hour(1))
		}
		// Not pruned, but indexing starts at block 2: a window reaching block 2's
		// timestamp may miss unindexed earlier blocks of the same second.
		exec(ctx, t, `UPDATE prune_state SET pruned_through=0, pruned_through_ts=0; DELETE FROM transactions WHERE block_number<2; DELETE FROM blocks WHERE number<2`)
		_, e = client.GetTransactionHistory(ctx, &indexerv2.GetTransactionHistoryRequest{Bucket: hourBucket, TimeRange: window(hour(2), hour(5))})
		v2RequireReason(t, e, codes.Unavailable, "INDEXER_BEHIND")
		if got, w := history(ctx, t, &indexerv2.GetTransactionHistoryRequest{Bucket: hourBucket, TimeRange: window(hour(2)+1, hour(5))}), (map[uint64]uint64{hour(2): 1, hour(3): 0, hour(4): 2, hour(5): 1}); !reflect.DeepEqual(got, w) {
			t.Fatalf("after the index floor %v, want %v", got, w)
		}
		view, e = client.GetChainView(ctx, &indexerv2.GetChainViewRequest{})
		if e != nil || view.PrunedThroughTimestamp != nil {
			t.Fatalf("unpruned chain view pruned_through_timestamp=%v err=%v, want absent", view.PrunedThroughTimestamp, e)
		}
	})

	t.Run("chain_stats", func(t *testing.T) {
		ctx := reset(t)
		exec(ctx, t, `UPDATE chain_counters SET count=7 WHERE name='addresses_total'; UPDATE chain_counters SET count=2 WHERE name='tokens_total'`)
		s, e := client.GetChainStats(ctx, &indexerv2.GetChainStatsRequest{})
		if e != nil {
			t.Fatal(e)
		}
		if s.GetTotalBlocks() != 5 || s.GetTotalTransactions() != 5 || s.GetTotalAddresses() != 7 || s.GetTotalTokens() != 2 {
			t.Fatalf("counters %v", s)
		}
		// Blocks 0..5 are one second apart.
		if s.AverageBlockTime == nil || *s.AverageBlockTime != 1 || !s.GetStatsComplete() || s.StatsBackfilledThroughBlock != nil {
			t.Fatalf("block time / backfill state %v", s)
		}
		if s.GetPage().GetConsistency() != indexerv2.Consistency_CONSISTENCY_CURRENT || s.GetPage().GetReadAt().GetBlockNumber() != 5 {
			t.Fatalf("page %v", s.GetPage())
		}
		exec(ctx, t, `INSERT INTO stats_backfill(id,target,through) VALUES (1,100,-1)`)
		s, e = client.GetChainStats(ctx, &indexerv2.GetChainStatsRequest{})
		if e != nil || s.GetStatsComplete() || s.StatsBackfilledThroughBlock != nil {
			t.Fatalf("backfill that has not counted a block yet: %v err=%v", s, e)
		}
		exec(ctx, t, `UPDATE stats_backfill SET through=40 WHERE id=1`)
		s, e = client.GetChainStats(ctx, &indexerv2.GetChainStatsRequest{})
		if e != nil || s.GetStatsComplete() || s.StatsBackfilledThroughBlock == nil || *s.StatsBackfilledThroughBlock != 40 {
			t.Fatalf("running backfill: %v err=%v", s, e)
		}
	})

	t.Run("daily_stats", func(t *testing.T) {
		ctx := reset(t)
		exec(ctx, t, `INSERT INTO daily_stats(date,total_blocks,total_transactions,total_gas_used,avg_gas_price,successful_txs,failed_txs,active_addresses,new_addresses,avg_block_time,avg_block_size,new_contracts,token_transfer_count,cumulative_transactions,cumulative_addresses,cumulative_contracts) VALUES
 ('2023-11-14',10,20,30,40,18,2,5,3,2.5,600,1,4,100,50,7),
 ('2023-11-15',11,21,31,41,19,2,6,4,2.0,601,0,5,121,54,7),
 ('2023-11-17',1,1,1,1,1,0,1,1,1.0,1,0,0,122,55,7)`)
		p, e := client.GetDailyStats(ctx, &indexerv2.GetDailyStatsRequest{FromDate: "2023-11-14", ToDate: "2023-11-16"})
		if e != nil {
			t.Fatal(e)
		}
		if len(p.GetDays()) != 2 || p.GetDays()[0].GetDate() != "2023-11-14" || p.GetDays()[1].GetDate() != "2023-11-15" {
			t.Fatalf("days %v", p.GetDays())
		}
		d := p.GetDays()[0]
		if d.GetTotalTransactions() != 20 || d.GetAverageGasPrice() != "40" || d.GetFailedTransactions() != 2 || d.GetAverageBlockTime() != 2.5 || d.GetCumulativeTransactions() != 100 || d.GetCumulativeContracts() != 7 {
			t.Fatalf("day fields %v", d)
		}
		for name, r := range map[string]*indexerv2.GetDailyStatsRequest{
			"bad date":       {FromDate: "2023-11-1", ToDate: "2023-11-16"},
			"missing date":   {FromDate: "2023-11-14"},
			"reversed":       {FromDate: "2023-11-16", ToDate: "2023-11-14"},
			"over 3660 days": {FromDate: "2000-01-01", ToDate: "2023-11-14"},
		} {
			_, e := client.GetDailyStats(ctx, r)
			if e == nil {
				t.Fatalf("%s: accepted", name)
			}
			v2RequireReason(t, e, codes.InvalidArgument, "INVALID_FILTER")
		}
	})

	t.Run("gas_prices", func(t *testing.T) {
		ctx := reset(t)
		exec(ctx, t, `UPDATE transactions SET gas_price=block_number*1000000000; UPDATE blocks SET base_fee_per_gas=7 WHERE number=5;
 INSERT INTO transactions (hash,block_number,block_timestamp,tx_index,from_address,to_address,value,gas_used,gas_price,nonce,tx_type,input_data,status) VALUES ('0x'||lpad('9999',64,'0'),5,1700000005,1,'0xaaa0000000000000000000000000000000000001','0xbbb0000000000000000000000000000000000002',0,21000,0,1,0,'0x',1)`)
		g, e := client.GetGasPrices(ctx, &indexerv2.GetGasPricesRequest{})
		if e != nil {
			t.Fatal(e)
		}
		// Non-zero prices 1..5 gwei; the zero-price transaction is sampled but ignored.
		if g.GetSlow() != "2000000000" || g.GetNormal() != "3000000000" || g.GetFast() != "4000000000" || g.GetBaseFeePerGas() != "7" || g.GetSampledPrices() != 5 {
			t.Fatalf("all transactions: %v", g)
		}
		// The newest three transactions: the zero price in block 5, then 5 and 4 gwei.
		g, e = client.GetGasPrices(ctx, &indexerv2.GetGasPricesRequest{SampleSize: 3})
		if e != nil || g.GetSlow() != "4000000000" || g.GetNormal() != "4000000000" || g.GetFast() != "5000000000" || g.GetSampledPrices() != 2 {
			t.Fatalf("sample of 3: %v err=%v", g, e)
		}
		exec(ctx, t, `UPDATE transactions SET gas_price=0; UPDATE blocks SET base_fee_per_gas=NULL`)
		g, e = client.GetGasPrices(ctx, &indexerv2.GetGasPricesRequest{SampleSize: 50000})
		if e != nil || g.Slow != nil || g.Normal != nil || g.Fast != nil || g.BaseFeePerGas != nil || g.GetSampledPrices() != 0 {
			t.Fatalf("no non-zero prices: %v err=%v", g, e)
		}
	})

	t.Run("op_deposits", func(t *testing.T) {
		ctx := reset(t)
		l1a, l1b := "0x"+hex.EncodeToString(v2Hash(0xa1)), "0x"+hex.EncodeToString(v2Hash(0xb1))
		exec(ctx, t, `INSERT INTO op_deposits(l2_tx_hash,l1_block_number,l1_block_timestamp,l1_tx_hash,l1_tx_origin) VALUES
 ($1,10,1690000000,$4,'0xAbC0000000000000000000000000000000000001'),
 ($2,11,1690000012,$5,'0xDdD0000000000000000000000000000000000002'),
 ($3,11,1690000012,$5,'0xDdD0000000000000000000000000000000000002')`,
			"0x"+hex.EncodeToString(v2TxHash(1)), "0x"+hex.EncodeToString(v2TxHash(2)), "0x"+hex.EncodeToString(v2TxHash(3)), l1a, l1b)
		d, e := client.GetOPDeposit(ctx, &indexerv2.GetOPDepositRequest{L2TransactionHash: v2TxHash(2)})
		if e != nil {
			t.Fatal(e)
		}
		dep := d.GetDeposit()
		if dep.GetKey().GetL1BlockNumber() != 11 || !bytes.Equal(dep.GetKey().GetL2TransactionHash(), v2TxHash(2)) || !bytes.Equal(dep.GetL1TransactionHash(), v2Hash(0xb1)) || !bytes.Equal(dep.GetL1Origin(), v2Address("ddd0000000000000000000000000000000000002")) || dep.GetL1BlockTimestamp() != 1690000012 {
			t.Fatalf("deposit %v", dep)
		}
		_, e = client.GetOPDeposit(ctx, &indexerv2.GetOPDepositRequest{L2TransactionHash: v2TxHash(5)})
		v2RequireReason(t, e, codes.NotFound, "OBJECT_NOT_FOUND")
		_, e = client.GetOPDeposit(ctx, &indexerv2.GetOPDepositRequest{L2TransactionHash: v2Address("ddd0000000000000000000000000000000000002")})
		v2RequireReason(t, e, codes.InvalidArgument, "INVALID_FILTER")

		list := func(r *indexerv2.ListOPDepositsRequest) []string {
			t.Helper()
			var got []string
			for n := 0; n < 10; n++ {
				p, e := client.ListOPDeposits(ctx, r)
				if e != nil {
					t.Fatal(e)
				}
				for _, x := range p.GetDeposits() {
					got = append(got, fmt.Sprintf("%d/%x", x.GetKey().GetL1BlockNumber(), x.GetKey().GetL2TransactionHash()[30:]))
				}
				if p.GetPage().GetNextStartAfter() == nil {
					return got
				}
				r.Read = v2Resume(p.GetPage())
				if r.Page == nil {
					r.Page = &indexerv2.PageRequest{}
				}
				r.Page.StartAfter = p.GetPage().GetNextStartAfter()
			}
			t.Fatal("no terminal page")
			return nil
		}
		if got := list(&indexerv2.ListOPDepositsRequest{Page: &indexerv2.PageRequest{PageSize: 1}}); !reflect.DeepEqual(got, []string{"11/1003", "11/1002", "10/1001"}) {
			t.Fatalf("paged deposits %v", got)
		}
		if got := list(&indexerv2.ListOPDepositsRequest{L1TransactionHash: v2Hash(0xb1)}); !reflect.DeepEqual(got, []string{"11/1003", "11/1002"}) {
			t.Fatalf("by L1 transaction %v", got)
		}
		if got := list(&indexerv2.ListOPDepositsRequest{L1Origins: &indexerv2.AddressSet{Addresses: [][]byte{v2Address("abc0000000000000000000000000000000000001")}}}); !reflect.DeepEqual(got, []string{"10/1001"}) {
			t.Fatalf("by L1 origin %v", got)
		}
		if got := list(&indexerv2.ListOPDepositsRequest{L1BlockRange: &indexerv2.BlockRange{ToBlock: ptrV2(uint64(10))}}); !reflect.DeepEqual(got, []string{"10/1001"}) {
			t.Fatalf("by L1 block range %v", got)
		}
		if got := list(&indexerv2.ListOPDepositsRequest{L1Origins: &indexerv2.AddressSet{}}); len(got) != 0 {
			t.Fatalf("empty origin set matched %v", got)
		}
		_, e = client.ListOPDeposits(ctx, &indexerv2.ListOPDepositsRequest{L1TransactionHash: v2Address("abc0000000000000000000000000000000000001")})
		v2RequireReason(t, e, codes.InvalidArgument, "INVALID_FILTER")
		// Deposits are not pruned with L2 history: the last page ends at the
		// end of the range, and a deposit of a pruned L2 block stays readable.
		exec(ctx, t, `UPDATE prune_state SET pruned_through=1, pruned_through_ts=1700000001`)
		p, e := client.ListOPDeposits(ctx, &indexerv2.ListOPDepositsRequest{})
		if e != nil || len(p.GetDeposits()) != 3 || p.GetPage().GetEndedAt() != indexerv2.EndedAt_ENDED_AT_END_OF_RANGE {
			t.Fatalf("pruned deployment: %d deposits, ended_at=%s, err=%v", len(p.GetDeposits()), p.GetPage().GetEndedAt(), e)
		}
		if _, e = client.GetOPDeposit(ctx, &indexerv2.GetOPDepositRequest{L2TransactionHash: v2TxHash(1)}); e != nil {
			t.Fatalf("deposit of a pruned L2 block: %v", e)
		}
	})

	t.Run("token_inventory", func(t *testing.T) {
		ctx := reset(t)
		token := "0xddd0000000000000000000000000000000000004"
		exec(ctx, t, `INSERT INTO nft_tokens(token_address,token_id,owner,token_uri,block_number) VALUES
 ($1,1,'0xaaa0000000000000000000000000000000000001','ipfs://1',3),
 ($1,2,'0xbbb0000000000000000000000000000000000002',NULL,4),
 ($1,10,'0xaaa0000000000000000000000000000000000001','ipfs://10',5),
 ($1,5,'0x0000000000000000000000000000000000000000','ipfs://burned',5),
 ('0xeee0000000000000000000000000000000000005',3,'0xaaa0000000000000000000000000000000000001',NULL,5)`, token)
		tokenAddress := v2Address(token[2:])
		var got []string
		r := &indexerv2.ListTokenInventoryRequest{TokenAddress: tokenAddress, Page: &indexerv2.PageRequest{PageSize: 1}}
		for n := 0; n < 10; n++ {
			p, e := client.ListTokenInventory(ctx, r)
			if e != nil {
				t.Fatal(e)
			}
			for _, x := range p.GetItems() {
				got = append(got, x.GetKey().GetTokenId())
			}
			if p.GetPage().GetNextStartAfter() == nil {
				break
			}
			r.Read = v2Resume(p.GetPage())
			r.Page.StartAfter = p.GetPage().GetNextStartAfter()
		}
		// Token ids order numerically, not as text; the burned id 5 (owned by
		// the zero address) is not inventory.
		if !reflect.DeepEqual(got, []string{"10", "2", "1"}) {
			t.Fatalf("inventory %v", got)
		}
		if p, e := client.ListTokenInventory(ctx, &indexerv2.ListTokenInventoryRequest{TokenAddress: tokenAddress, TokenId: ptrV2("5")}); e != nil || len(p.GetItems()) != 0 {
			t.Fatalf("burned token id listed: %v err=%v", p, e)
		}
		p, e := client.ListTokenInventory(ctx, &indexerv2.ListTokenInventoryRequest{TokenAddress: tokenAddress, TokenId: ptrV2("10")})
		if e != nil || len(p.GetItems()) != 1 {
			t.Fatalf("token id 10: %v err=%v", p, e)
		}
		item := p.GetItems()[0]
		if !bytes.Equal(item.GetOwner(), v2Address("aaa0000000000000000000000000000000000001")) || item.GetTokenUri() != "ipfs://10" || item.GetBlockNumber() != 5 || !bytes.Equal(item.GetKey().GetTokenAddress(), tokenAddress) {
			t.Fatalf("item %v", item)
		}
		for name, r := range map[string]*indexerv2.ListTokenInventoryRequest{
			"missing token":     {},
			"short token":       {TokenAddress: tokenAddress[:19]},
			"leading zero id":   {TokenAddress: tokenAddress, TokenId: ptrV2("02")},
			"negative id":       {TokenAddress: tokenAddress, TokenId: ptrV2("-1")},
			"another token key": {TokenAddress: tokenAddress, Read: v2Resume(p.GetPage()), Page: &indexerv2.PageRequest{StartAfter: &indexerv2.Key{Value: &indexerv2.Key_Inventory{Inventory: &indexerv2.InventoryKey{TokenAddress: v2Address("eee0000000000000000000000000000000000005"), TokenId: "3"}}}}},
		} {
			_, e := client.ListTokenInventory(ctx, r)
			if e == nil {
				t.Fatalf("%s: accepted", name)
			}
			if name == "another token key" {
				v2RequireReason(t, e, codes.InvalidArgument, "INVALID_KEY")
			} else {
				v2RequireReason(t, e, codes.InvalidArgument, "INVALID_FILTER")
			}
		}
	})

	t.Run("token_transfers_without_filter", func(t *testing.T) {
		ctx := reset(t)
		exec(ctx, t, `INSERT INTO token_transfers(tx_hash,log_index,token_address,from_address,to_address,value,block_number) VALUES
 ($1,0,'0xddd0000000000000000000000000000000000004','0xaaa0000000000000000000000000000000000001','0xbbb0000000000000000000000000000000000002',1,1),
 ($2,0,'0xeee0000000000000000000000000000000000005','0xccc0000000000000000000000000000000000003','0xbbb0000000000000000000000000000000000002',2,2)`,
			"0x"+hex.EncodeToString(v2TxHash(1)), "0x"+hex.EncodeToString(v2TxHash(2)))
		p, e := client.ListTokenTransfers(ctx, &indexerv2.ListTokenTransfersRequest{})
		if e != nil || len(p.GetTransfers()) != 2 {
			t.Fatalf("all transfers: %v err=%v", p, e)
		}
	})

	// An empty transaction_types, destinations or any_party set matches no
	// transaction: the read answers with nothing instead of scanning rows (for
	// any_party, every contract creation) to its budget.
	t.Run("transaction_filters_that_match_nothing", func(t *testing.T) {
		ctx := reset(t)
		// More contract creations than a scan's budget, all in block 5.
		exec(ctx, t, `INSERT INTO transactions (hash,block_number,block_timestamp,tx_index,from_address,to_address,value,gas_used,gas_price,nonce,tx_type,input_data,status)
 SELECT '0x'||lpad(to_hex(1048576+i),64,'0'),5,1700000005,i,'0xaaa0000000000000000000000000000000000001',NULL,1,21000,1,0,0,'0x',1 FROM generate_series(1,$1) i`, v2svc.MaxRows+1)
		window := &indexerv2.TimeRange{FromTimestamp: ptrV2(uint64(historyBase)), ToTimestamp: ptrV2(uint64(1_700_000_100))}
		for name, f := range map[string]*indexerv2.TransactionFilter{
			"empty transaction_types": {TransactionTypes: &indexerv2.TransactionTypeSet{}},
			"empty destinations":      {Destinations: &indexerv2.DestinationPredicates{}},
			"empty any_party":         {AnyParty: &indexerv2.AddressSet{}},
		} {
			p, e := client.ListTransactions(ctx, &indexerv2.ListTransactionsRequest{Filter: f})
			if e != nil || len(p.GetTransactions()) != 0 || p.GetPage().GetNextStartAfter() != nil || p.GetPage().GetEndedAt() != indexerv2.EndedAt_ENDED_AT_END_OF_RANGE {
				t.Fatalf("%s: ListTransactions page %v err=%v, want no rows, END_OF_RANGE", name, p.GetPage(), e)
			}
			c, e := client.CountTransactions(ctx, &indexerv2.CountTransactionsRequest{Filter: f})
			if e != nil || c.GetCount() != 0 {
				t.Fatalf("%s: CountTransactions=%d err=%v, want 0", name, c.GetCount(), e)
			}
			got := history(ctx, t, &indexerv2.GetTransactionHistoryRequest{Bucket: indexerv2.TimeBucket_TIME_BUCKET_HOUR, TimeRange: window, Filter: f})
			if !reflect.DeepEqual(got, map[uint64]uint64{historyBase: 0}) {
				t.Fatalf("%s: history %v, want one empty bucket", name, got)
			}
		}
	})

	// An empty address or token set matches nothing on the current-state and
	// creation lists too: the read ends at once instead of scanning rows to
	// its budget.
	t.Run("empty_sets_match_nothing_without_a_scan", func(t *testing.T) {
		ctx := reset(t)
		for _, q := range []string{
			`INSERT INTO address_stats(address,tx_count,sent_count,first_seen,last_seen,is_contract) SELECT '0xcd'||lpad(to_hex(i),38,'0'),1,1,1,1,false FROM generate_series(1,$1) i`,
			`INSERT INTO contracts(address,bytecode,creator,creation_tx,block_number) SELECT '0xcd'||lpad(to_hex(i),38,'0'),'0x60','0xaaa0000000000000000000000000000000000001','0x'||lpad(to_hex(i),64,'0'),1 FROM generate_series(1,$1) i`,
			`INSERT INTO tokens(address,symbol,name,decimals,token_type,total_supply,holder_count,transfer_count,block_number) SELECT '0xcd'||lpad(to_hex(i),38,'0'),'T','T',18,'ERC20',1,1,1,1 FROM generate_series(1,$1) i`,
			`INSERT INTO token_balances_current(token_address,address,balance,block_number) SELECT '0xeee0000000000000000000000000000000000005','0xcd'||lpad(to_hex(i),38,'0'),1,1 FROM generate_series(1,$1) i`,
		} {
			exec(ctx, t, q, v2svc.MaxRows+1)
		}
		empty := &indexerv2.AddressSet{}
		token := v2Address("eee0000000000000000000000000000000000005")
		ended := func(name string, p *indexerv2.PageInfo, n int, e error) {
			t.Helper()
			if e != nil || n != 0 || p.GetNextStartAfter() != nil || p.GetEndedAt() != indexerv2.EndedAt_ENDED_AT_END_OF_RANGE {
				t.Fatalf("%s: %d rows, page %v err=%v, want no rows and END_OF_RANGE", name, n, p, e)
			}
		}
		c, e := client.ListContracts(ctx, &indexerv2.ListContractsRequest{Addresses: empty})
		ended("contracts", c.GetPage(), len(c.GetContracts()), e)
		k, e := client.ListTokens(ctx, &indexerv2.ListTokensRequest{Addresses: empty})
		ended("tokens", k.GetPage(), len(k.GetTokens()), e)
		a, e := client.ListAddresses(ctx, &indexerv2.ListAddressesRequest{Addresses: empty})
		ended("addresses", a.GetPage(), len(a.GetAddresses()), e)
		b, e := client.ListBalances(ctx, &indexerv2.ListBalancesRequest{Addresses: empty})
		ended("balances by address", b.GetPage(), len(b.GetBalances()), e)
		b, e = client.ListBalances(ctx, &indexerv2.ListBalancesRequest{Tokens: empty})
		ended("balances by token", b.GetPage(), len(b.GetBalances()), e)
		h, e := client.ListHolders(ctx, &indexerv2.ListHoldersRequest{TokenAddress: token, Addresses: empty})
		ended("holders", h.GetPage(), len(h.GetHolders()), e)
	})

	// A filtered history count keeps only each matching transaction's
	// timestamp: the response size budget of a list does not apply to it.
	t.Run("filtered_history_is_not_charged_response_size", func(t *testing.T) {
		ctx := reset(t)
		// 720 transactions of 24 KiB input each, over 16 MiB together.
		exec(ctx, t, `INSERT INTO transactions (hash,block_number,block_timestamp,tx_index,from_address,to_address,value,gas_used,gas_price,nonce,tx_type,input_data,status)
 SELECT '0x'||lpad(to_hex(1048576+i),64,'0'),2,1700000002,i,'0xaaa0000000000000000000000000000000000001','0xbbb0000000000000000000000000000000000002',1,21000,1,0,0,'0x'||repeat('ab',24576),1 FROM generate_series(1,720) i`)
		window := &indexerv2.TimeRange{FromTimestamp: ptrV2(uint64(historyBase)), ToTimestamp: ptrV2(uint64(1_700_000_100))}
		got := history(ctx, t, &indexerv2.GetTransactionHistoryRequest{Bucket: indexerv2.TimeBucket_TIME_BUCKET_HOUR, TimeRange: window,
			Filter: &indexerv2.TransactionFilter{AnyParty: &indexerv2.AddressSet{Addresses: [][]byte{v2Address("aaa0000000000000000000000000000000000001")}}}})
		if !reflect.DeepEqual(got, map[uint64]uint64{historyBase: 725}) {
			t.Fatalf("history %v, want 725 in one bucket", got)
		}
	})

	// Internal calls filter any_party in SQL: a page holds the address's calls
	// however far apart they are, and an empty set ends the range at once.
	t.Run("internal_any_party_in_sql", func(t *testing.T) {
		ctx := reset(t)
		// The sparse address's two calls are in block 1, below more calls of
		// others than a scan's budget.
		exec(ctx, t, `INSERT INTO internal_transactions(tx_hash,block_number,trace_address,from_address,to_address,value,timestamp)
 SELECT $1,5,i::text,'0xccc0000000000000000000000000000000000003','0xddd0000000000000000000000000000000000004',0,1700000005 FROM generate_series(1,$2) i`,
			"0x"+hex.EncodeToString(v2TxHash(5)), v2svc.MaxRows+1)
		exec(ctx, t, `INSERT INTO internal_transactions(tx_hash,block_number,trace_address,from_address,to_address,value,timestamp) VALUES
 ($1,1,'0','0xeee0000000000000000000000000000000000005','0xddd0000000000000000000000000000000000004',0,1700000001),
 ($1,1,'1','0xddd0000000000000000000000000000000000004','0xeee0000000000000000000000000000000000005',0,1700000001)`, "0x"+hex.EncodeToString(v2TxHash(1)))
		p, e := client.ListInternalTransactions(ctx, &indexerv2.ListInternalTransactionsRequest{Filter: &indexerv2.InternalFilter{AnyParty: &indexerv2.AddressSet{Addresses: [][]byte{v2Address("eee0000000000000000000000000000000000005")}}}})
		if e != nil || len(p.GetInternalTransactions()) != 2 || p.GetPage().GetEndedAt() != indexerv2.EndedAt_ENDED_AT_END_OF_RANGE {
			t.Fatalf("sparse any_party: %d calls, page %v err=%v, want both calls and END_OF_RANGE", len(p.GetInternalTransactions()), p.GetPage(), e)
		}
		p, e = client.ListInternalTransactions(ctx, &indexerv2.ListInternalTransactionsRequest{Filter: &indexerv2.InternalFilter{AnyParty: &indexerv2.AddressSet{}}})
		if e != nil || len(p.GetInternalTransactions()) != 0 || p.GetPage().GetNextStartAfter() != nil || p.GetPage().GetEndedAt() != indexerv2.EndedAt_ENDED_AT_END_OF_RANGE {
			t.Fatalf("empty any_party: page %v err=%v, want no calls and END_OF_RANGE", p.GetPage(), e)
		}
	})
}
