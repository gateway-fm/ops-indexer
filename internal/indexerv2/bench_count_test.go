package indexerv2

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	pb "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
	"github.com/gateway-fm/chain-indexer/internal/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"google.golang.org/grpc/status"
)

func benchEnvInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

func benchAddr(i int) []byte {
	b := make([]byte, 20)
	for j := 19; j >= 0 && i > 0; j-- {
		b[j] = byte(i)
		i >>= 8
	}
	b[0] = 0xaa
	return b
}

// BenchmarkCountTransactionsMatchAnyService prices the whole v2
// CountTransactions call (snapshot, dataset and block-coverage checks, then the
// count) for a filter with only match_any over the retained range, on a chain
// shaped like a busy devnet: COUNT_BENCH_BLOCKS blocks (default 1M) with
// COUNT_BENCH_TXS_PER_BLOCK transactions each (default 2). Run with
// -benchtime Nx.
func BenchmarkCountTransactionsMatchAnyService(b *testing.B) {
	blocks := benchEnvInt("COUNT_BENCH_BLOCKS", 1_000_000)
	perBlock := benchEnvInt("COUNT_BENCH_TXS_PER_BLOCK", 2)
	pool := benchEnvInt("COUNT_BENCH_ADDRESSES", 100_000)
	ctx := context.Background()

	pgC, err := postgres.RunContainer(ctx,
		testcontainers.WithImage("postgres:15-alpine"),
		postgres.WithDatabase("benchdb"), postgres.WithUsername("bench"), postgres.WithPassword("bench"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		b.Skipf("postgres testcontainer unavailable: %v", err)
	}
	defer func() { _ = pgC.Terminate(context.Background()) }()
	dsn, err := pgC.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		b.Fatal(err)
	}
	database, err := db.New(dsn)
	if err != nil {
		b.Fatal(err)
	}
	defer database.Close()
	if err := database.Migrate(); err != nil {
		b.Fatal(err)
	}
	raw, err := pgxpool.New(ctx, dsn)
	if err != nil {
		b.Fatal(err)
	}
	defer raw.Close()

	seedStart := time.Now()
	// The watermark trigger is per row; a single COPY of every block would
	// update its one row a million times in one transaction. Seed without it
	// and set the watermark once, as an already indexed chain would have it.
	for _, q := range []string{`ALTER TABLE blocks DISABLE TRIGGER indexer_block_coverage_write`} {
		if _, err := raw.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := raw.CopyFrom(ctx, pgx.Identifier{"blocks"},
		[]string{"number", "hash", "parent_hash", "timestamp", "gas_used", "gas_limit", "transaction_count"},
		pgx.CopyFromSlice(blocks, func(i int) ([]any, error) {
			n := int64(i + 1)
			return []any{n, fmt.Sprintf("0x%064x", n), fmt.Sprintf("0x%064x", n-1), int64(1_700_000_000) + n*2,
				int64(21000), int64(30_000_000), int64(perBlock)}, nil
		})); err != nil {
		b.Fatal(err)
	}
	total := blocks * perBlock
	if _, err := raw.CopyFrom(ctx, pgx.Identifier{"transactions"},
		[]string{"hash", "block_number", "block_timestamp", "tx_index", "from_address", "to_address",
			"value", "gas_used", "gas_price", "gas_limit", "tx_type", "input_data", "status", "categories"},
		pgx.CopyFromSlice(total, func(i int) ([]any, error) {
			n := int64(i/perBlock + 1)
			return []any{fmt.Sprintf("0x%064x", i+1), n, int64(1_700_000_000) + n*2, int64(i % perBlock),
				hexString(benchAddr(i % pool)), hexString(benchAddr((i + 1) % pool)),
				"1", int64(21000), int64(1), int64(21000), int64(0), "0x", int64(1), int16(0)}, nil
		})); err != nil {
		b.Fatal(err)
	}
	for _, q := range []string{
		`ALTER TABLE blocks ENABLE ALWAYS TRIGGER indexer_block_coverage_write`,
		`UPDATE indexer_block_coverage SET highest=(SELECT max(number) FROM blocks), revision=gen_random_uuid() WHERE id=1`,
		`UPDATE indexer_dataset_metadata SET chain_id='31337', genesis_hash=decode(repeat('00',32),'hex') WHERE id=1`,
		`ANALYZE`,
	} {
		if _, err := raw.Exec(ctx, q); err != nil {
			b.Fatal(err)
		}
	}
	b.Logf("seeded %d blocks, %d transactions in %s", blocks, total, time.Since(seedStart).Round(time.Second))

	s := New(database, nil, func() bool { return true })
	view, err := s.GetChainView(ctx, &pb.GetChainViewRequest{})
	if err != nil {
		b.Fatal(err)
	}
	// from_block = the read's first retained block: history_from_block once
	// anything is pruned, else the run floor (from_block 0 below the lowest
	// indexed block answers INDEXER_BEHIND).
	floor := max(view.GetPage().GetHistoryFromBlock(), view.GetPage().GetRunFloorBlock())
	b.Logf("history_from_block=%d run_floor=%d", view.GetPage().GetHistoryFromBlock(), view.GetPage().GetRunFloorBlock())

	for _, n := range []int{10, 100, 1000} {
		set := &pb.AddressSet{}
		for i := 0; i < n; i++ {
			set.Addresses = append(set.Addresses, benchAddr(i*7))
		}
		hashes := &pb.HashSet{}
		for i := 0; i < 10; i++ {
			h := make([]byte, 32)
			h[31] = byte(i*13 + 1)
			hashes.Hashes = append(hashes.Hashes, h)
		}
		req := &pb.CountTransactionsRequest{Filter: &pb.TransactionFilter{
			BlockRange: &pb.BlockRange{FromBlock: &floor},
			MatchAny:   &pb.TransactionMatchAny{From: set, To: set, TransactionHashes: hashes},
		}}
		b.Run(fmt.Sprintf("addresses=%d", n), func(b *testing.B) {
			lat := make([]time.Duration, 0, b.N)
			var count uint64
			for i := 0; i < b.N; i++ {
				start := time.Now()
				r, err := s.CountTransactions(ctx, req)
				if err != nil {
					b.Fatalf("%v %v", err, status.Convert(err).Details())
				}
				lat = append(lat, time.Since(start))
				count = r.GetCount()
			}
			if count == 0 {
				b.Fatal("zero count")
			}
			b.ReportMetric(float64(percentile(lat, 50).Microseconds())/1000, "p50-ms")
			b.ReportMetric(float64(percentile(lat, 95).Microseconds())/1000, "p95-ms")
			b.ReportMetric(float64(count), "count")
		})
	}
}

func percentile(d []time.Duration, p int) time.Duration {
	s := append([]time.Duration(nil), d...)
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
	if len(s) == 0 {
		return 0
	}
	return s[(len(s)-1)*p/100]
}
