package db

import (
	"context"
	"fmt"
	"testing"
)

// BenchmarkV1ReadPaths prices the read paths the v1 ListTransactions handler
// serves: the unfiltered feed and the address feed, on the first page and on a
// page that continues from the middle of the chain. The sub-benchmark names
// match the baseline file on main, where the handler called
// GetTransactionsWithCategories and GetTransactionsByAddress instead.
func BenchmarkV1ReadPaths(b *testing.B) {
	runScaled(b, func(b *testing.B, d *DB) {
		ctx := context.Background()
		mid := seededBlockHead(b, d) / 2
		addr := benchSeededAddr(7)
		midPage := func(f V1TransactionFilter) V1PageInput {
			bounded := f
			bounded.To = mid
			// A short page, so the address feed (about ten rows below mid-chain at
			// 100k) still has a continuation.
			r, err := d.V1Transactions(ctx, bounded, V1PageInput{Limit: 3})
			if err != nil || r.Next == nil {
				b.Fatalf("mid-chain cursor: %v (next %v)", err, r.Next)
			}
			return V1PageInput{Limit: 25, Position: *r.Next}
		}
		cases := []struct {
			name string
			f    V1TransactionFilter
			in   func() V1PageInput
		}{
			{"feed-first", V1TransactionFilter{}, func() V1PageInput { return V1PageInput{Limit: 25} }},
			{"feed-mid", V1TransactionFilter{}, func() V1PageInput { return midPage(V1TransactionFilter{}) }},
			{"address-first", V1TransactionFilter{Address: addr, Direction: "both"}, func() V1PageInput { return V1PageInput{Limit: 25} }},
			{"address-mid", V1TransactionFilter{Address: addr, Direction: "both"}, func() V1PageInput {
				return midPage(V1TransactionFilter{Address: addr, Direction: "both"})
			}},
		}
		for _, c := range cases {
			in := c.in()
			b.Run(c.name, func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					r, err := d.V1Transactions(ctx, c.f, in)
					if err != nil {
						b.Fatal(err)
					}
					if len(r.Rows) == 0 {
						b.Fatal("empty page")
					}
				}
			})
		}
	})
}

// BenchmarkCountTransactionsMatchAny prices the SQL the v2 CountTransactions
// runs for a filter with only match_any (sender or recipient in a set, or the
// hash in a set) over the whole retained range: what OPS needs for a viewer's
// exact transaction total.
func BenchmarkCountTransactionsMatchAny(b *testing.B) {
	runScaled(b, func(b *testing.B, d *DB) {
		ctx := context.Background()
		head := int64(seededBlockHead(b, d))
		for _, n := range []int{10, 100, 1000} {
			addrs := make([]string, n)
			for i := range addrs {
				addrs[i] = benchSeededAddr(i * 3)
			}
			hashes := make([]string, 10)
			for i := range hashes {
				hashes[i] = fmt.Sprintf("0xtx%062d", i*997)
			}
			b.Run(fmt.Sprintf("addresses=%d", n), func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					var count int64
					if err := d.pool.QueryRow(ctx, `
						SELECT count(*) FROM transactions r
						WHERE r.block_number BETWEEN $1 AND $2
						  AND (r.from_address=ANY($3::text[]) OR r.to_address=ANY($4::text[]) OR r.hash=ANY($5::text[]))`,
						int64(0), head, addrs, addrs, hashes).Scan(&count); err != nil {
						b.Fatal(err)
					}
					if count == 0 {
						b.Fatal("zero count")
					}
				}
			})
		}
	})
}

// BenchmarkV1AccountsCatalog prices the accounts catalog (address_stats by
// tx_count DESC, address ASC): the first page and a page 2,000 rows deep.
func BenchmarkV1AccountsCatalog(b *testing.B) {
	runScaled(b, func(b *testing.B, d *DB) {
		ctx := context.Background()
		first := V1PageInput{Limit: 25}
		r, err := d.V1Addresses(ctx, V1PageInput{Limit: 1000, Page: 3})
		if err != nil || len(r.Rows) == 0 {
			b.Fatalf("deep page: %v", err)
		}
		last := r.Rows[len(r.Rows)-1]
		probe, err := d.V1Addresses(ctx, first)
		if err != nil || probe.Next == nil {
			b.Fatalf("first page: %v", err)
		}
		deep := V1PageInput{Limit: 25, Position: V1PagePosition{Key: []string{v1I(last.TxCount), last.Address}, Source: probe.Next.Source, Page: 80}}
		for _, c := range []struct {
			name string
			in   V1PageInput
		}{{"first", first}, {"deep", deep}} {
			b.Run(c.name, func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					if r, err := d.V1Addresses(ctx, c.in); err != nil || len(r.Rows) == 0 {
						b.Fatalf("%v", err)
					}
				}
			})
		}
	})
}
