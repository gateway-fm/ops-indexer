package db

// TestReadBenchSeed seeds the database the read-path benchmark
// (internal/grpcserver BenchmarkReadPaths) reads: a partitioned history shaped
// like a long-running deployment, with V2-valid hashes and addresses. It runs
// only when READ_BENCH_DATABASE_URL is set, and writes to that database.
//
//	READ_BENCH_DATABASE_URL         a disposable database (it is migrated and written)
//	READ_BENCH_TXS                  the target transaction count (default 1,000,000)
//	READ_BENCH_TXS_PER_BLOCK        transactions per block (default 3)
//	READ_BENCH_BLOCKS_PER_SECOND    2 for a chain at two blocks a second; default one
//	                                block every two seconds
//
// The layout is fixed so scale points stay comparable:
//   - 30,000-block range partitions, created ahead before any row is written;
//   - 3 transactions per block (a lightly loaded chain), so the partition count
//     grows with the history: 1M transactions span 12 partitions, 10M span 112;
//   - token transfers (with their Transfer log) on 4% of transactions, an
//     internal call on half of them, an OP deposit on 0.1%;
//   - contract creations (to_address NULL) for about 1% of transactions, each
//     with its contracts row, and the named contracts and tokens spread over
//     the history (below a later prune watermark too);
//   - one address (0x…07) sending 2% of all transactions, a quarter of the
//     token transfers among them, spread evenly over the history, for address
//     feeds with deep pages.
//
// Seed each scale point into a new database: the newest block lands about now,
// which V1's wall-clock history windows need. Seeding is resumable after an
// interruption.
import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"
)

const (
	readBenchPartitionBlocks = 30000
)

// Address and hash expressions shared by every statement, as SQL.
const (
	rbEOA      = `('0x' || lpad(to_hex(%s), 40, '0'))`
	rbContract = `('0xcc' || lpad(to_hex(%s), 38, '0'))`
)

func rbEOAOf(expr string) string      { return fmt.Sprintf(rbEOA, expr) }
func rbContractOf(expr string) string { return fmt.Sprintf(rbContract, expr) }

func TestReadBenchSeed(t *testing.T) {
	dsn := os.Getenv("READ_BENCH_DATABASE_URL")
	if dsn == "" {
		t.Skip("READ_BENCH_DATABASE_URL is not set")
	}
	var err error
	target := 1_000_000
	if v := os.Getenv("READ_BENCH_TXS"); v != "" {
		if target, err = strconv.Atoi(v); err != nil || target < 1 {
			t.Fatal("READ_BENCH_TXS must be positive")
		}
	}
	readBenchTxsPerBlock := 3
	if v := os.Getenv("READ_BENCH_TXS_PER_BLOCK"); v != "" {
		if readBenchTxsPerBlock, err = strconv.Atoi(v); err != nil || readBenchTxsPerBlock < 1 {
			t.Fatal("READ_BENCH_TXS_PER_BLOCK must be positive")
		}
	}
	// Block n is at origin + n*tsMul/tsDiv seconds.
	tsMul, tsDiv := int64(2), int64(1)
	if os.Getenv("READ_BENCH_BLOCKS_PER_SECOND") == "2" {
		tsMul, tsDiv = 1, 2
	}
	ctx := context.Background()
	d, err := New(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	d.HiddenTxTypes = []int{}
	if err := d.Migrate(); err != nil {
		t.Fatal(err)
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := d.pool.Exec(ctx, q, args...); err != nil {
			t.Fatalf("%v\n%s", err, q)
		}
	}
	exec(`CREATE TABLE IF NOT EXISTS read_bench_seed (id int PRIMARY KEY CHECK (id = 1), blocks bigint NOT NULL, ts_origin bigint NOT NULL)`)
	var have, origin int64
	if err := d.pool.QueryRow(ctx, `SELECT blocks, ts_origin FROM read_bench_seed WHERE id = 1`).Scan(&have, &origin); err != nil {
		have, origin = 0, 0
	}
	want := int64((target + readBenchTxsPerBlock - 1) / readBenchTxsPerBlock)
	// Whole partitions only, so every scale point ends on a partition boundary.
	want = (want + readBenchPartitionBlocks - 1) / readBenchPartitionBlocks * readBenchPartitionBlocks
	if origin == 0 {
		// Block n is at origin + n*tsMul/tsDiv, the newest about now: V1's
		// DAY/WEEK history reads the last 30 days of wall-clock time. A later
		// top-up extends past now; seed a new database per scale point instead.
		origin = time.Now().Unix() - want*tsMul/tsDiv
		exec(`INSERT INTO read_bench_seed VALUES (1, 0, $1)`, origin)
	}
	if have >= want {
		// The history is there (a resumed or interrupted seed): rewrite the
		// current-state tables for it below.
		want = have
	}
	pool := want * int64(readBenchTxsPerBlock) / 10 // one address per ten transactions
	if pool < 10000 {
		pool = 10000
	}

	if have == 0 {
		// Genesis, then the cut on the empty history: the legacy partition ends at
		// 2 partitions, the rest are range partitions of readBenchPartitionBlocks.
		exec(`INSERT INTO blocks(number,hash,parent_hash,timestamp,gas_used,gas_limit,transaction_count)
			VALUES (0, '0x' || lpad(to_hex(4096), 64, '0'), '0x' || repeat('00', 32), $1, 0, 30000000, 0)`, origin)
		if err := d.cutHistory(ctx, RetentionConfig{PartitionBlocks: readBenchPartitionBlocks}); err != nil {
			t.Fatal(err)
		}
		exec(`UPDATE indexer_dataset_metadata SET chain_id = '31337', genesis_hash = decode(lpad(to_hex(4096), 64, '0'), 'hex') WHERE id = 1`)
	}
	for {
		made, err := d.EnsurePartitionsAhead(ctx, uint64(want), readBenchPartitionBlocks)
		if err != nil {
			t.Fatal(err)
		}
		if made == 0 {
			break
		}
	}
	// The deferred per-row coverage trigger would update its single row once per
	// seeded block; seed without it and set the watermark once at the end.
	exec(`ALTER TABLE blocks DISABLE TRIGGER indexer_block_coverage_write`)
	defer exec(`ALTER TABLE blocks ENABLE ALWAYS TRIGGER indexer_block_coverage_write`)

	hot := rbEOAOf("7")
	start := time.Now()
	for lo := have + 1; lo <= want; lo += readBenchPartitionBlocks {
		hi := min(lo+readBenchPartitionBlocks-1, want)
		chunk := time.Now()
		tx, err := d.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		run := func(q string, args ...any) {
			t.Helper()
			if _, err := tx.Exec(ctx, q, args...); err != nil {
				_ = tx.Rollback(ctx)
				t.Fatalf("%v\n%s", err, q)
			}
		}
		run(`INSERT INTO blocks(number,hash,parent_hash,timestamp,gas_used,gas_limit,base_fee_per_gas,transaction_count,miner,extra_data,state_root,transactions_root,receipts_root)
			SELECT n, '0x' || lpad(to_hex(n + 4096), 64, '0'), '0x' || lpad(to_hex(n + 4095), 64, '0'), $3 + n * $5 / $6,
			       21000 * $4, 30000000, 7, $4, '0x' || repeat('0', 40), '0x', '0x' || repeat('0', 64), '0x' || repeat('0', 64), '0x' || repeat('0', 64)
			FROM generate_series($1::bigint, $2::bigint) n`, lo, hi, origin, readBenchTxsPerBlock, tsMul, tsDiv)
		// One row per transaction with every derived value, read by the inserts below.
		run(`CREATE TEMP TABLE rb_chunk ON COMMIT DROP AS
			SELECT i, n, k, '0x' || md5('t' || i) || md5('u' || i) AS hash, $3 + n * $5 / $6 AS ts,
			       hashint8(i) & 2147483647 AS h, hashint8(i + 1000000007) & 2147483647 AS h2
			FROM generate_series($1::bigint, $2::bigint) n, generate_series(0, $4 - 1) k, LATERAL (SELECT (n - 1) * $4 + k AS i) x`,
			lo, hi, origin, readBenchTxsPerBlock, tsMul, tsDiv)
		run(fmt.Sprintf(`ALTER TABLE rb_chunk ADD COLUMN sender text, ADD COLUMN recipient text, ADD COLUMN transfer_to text;
			UPDATE rb_chunk SET
			  sender = CASE WHEN i %% 100 IN (0, 3) THEN %s ELSE %s END,
			  recipient = CASE WHEN i %% 25 = 3 THEN %s WHEN i %% 97 = 11 THEN NULL WHEN h2 %% 10 < 4 THEN %s ELSE %s END,
			  transfer_to = CASE WHEN i %% 25 = 3 THEN %s END`,
			hot, rbEOAOf("h % "+strconv.FormatInt(pool, 10)),
			rbContractOf("h2 % 5"), rbContractOf("h2 % 50"), rbEOAOf("h2 % "+strconv.FormatInt(pool, 10)),
			rbEOAOf("(h2 / 7) % "+strconv.FormatInt(pool, 10))))
		run(`INSERT INTO transactions(hash,block_number,tx_index,from_address,to_address,value,gas_used,gas_price,gas_limit,max_fee_per_gas,max_priority_fee_per_gas,nonce,tx_type,input_data,status,categories,block_timestamp)
			SELECT hash, n, k, sender, recipient, (h % 1000)::numeric * 1000000000000000, 21000 + h % 50000, 1000000000 + (h % 1000) * 1000000,
			       100000, 2000000000, 1000000, i / 100, 2, CASE WHEN transfer_to IS NULL THEN '0x' ELSE '0xa9059cbb' END,
			       CASE WHEN h % 50 = 0 THEN 0 ELSE 1 END, 0, ts
			FROM rb_chunk`)
		run(`INSERT INTO logs(tx_hash,log_index,address,topic0,topic1,topic2,data,block_number,timestamp)
			SELECT hash, k, recipient, '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef',
			       '0x' || lpad(substr(sender, 3), 64, '0'), '0x' || lpad(substr(transfer_to, 3), 64, '0'),
			       '0x' || lpad(to_hex(h % 1000000), 64, '0'), n, ts
			FROM rb_chunk WHERE transfer_to IS NOT NULL`)
		run(`INSERT INTO token_transfers(tx_hash,log_index,token_address,from_address,to_address,value,block_number,timestamp,transfer_type,token_type)
			SELECT hash, k, recipient, sender, transfer_to, h % 1000000, n, ts, 'transfer', 'ERC20'
			FROM rb_chunk WHERE transfer_to IS NOT NULL`)
		run(fmt.Sprintf(`INSERT INTO internal_transactions(tx_hash,block_number,trace_address,from_address,to_address,value,gas,gas_used,input,output,call_type,timestamp)
			SELECT hash, n, '0', COALESCE(recipient, sender), %s, 0, 50000, 20000, '0x', '0x', 'call', ts
			FROM rb_chunk WHERE h %% 2 = 0`, rbContractOf("(h / 3) % 50")))
		run(`INSERT INTO op_deposits(l2_tx_hash,l1_block_number,l1_block_timestamp,l1_tx_hash,l1_tx_origin)
			SELECT hash, 1000000 + n / 6, ts - 30, '0x' || md5('l1' || (i / 2000)) || md5('m1' || (i / 2000)), sender
			FROM rb_chunk WHERE i % 1000 = 17`)
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		exec(`UPDATE read_bench_seed SET blocks = $1 WHERE id = 1`, hi)
		t.Logf("blocks %d-%d seeded in %s", lo, hi, time.Since(chunk).Round(time.Millisecond))
	}

	// Current-state tables, rewritten at every scale point.
	exec(`TRUNCATE address_stats, tokens, token_balances_current, contracts, nft_tokens, daily_stats, chain_counters`)
	// Each address's counts as ingest keeps them: transactions it sent or
	// received, internal calls and token transfers it took part in. V2 sizes
	// a filtered page's first block window from them.
	exec(`INSERT INTO address_stats(address,tx_count,sent_count,internal_tx_count,token_transfer_count,first_seen,last_seen,is_contract)
		SELECT a, sum(tx), sum(sent), sum(itx), sum(tt), 1, $1, false FROM (
			SELECT from_address AS a, 1 AS tx, 1 AS sent, 0 AS itx, 0 AS tt FROM transactions
			UNION ALL SELECT to_address, 1, 0, 0, 0 FROM transactions WHERE to_address IS NOT NULL AND to_address <> from_address
			UNION ALL SELECT from_address, 0, 0, 1, 0 FROM internal_transactions
			UNION ALL SELECT to_address, 0, 0, 1, 0 FROM internal_transactions WHERE to_address IS NOT NULL AND to_address <> from_address
			UNION ALL SELECT from_address, 0, 0, 0, 1 FROM token_transfers
			UNION ALL SELECT to_address, 0, 0, 0, 1 FROM token_transfers WHERE to_address <> from_address
		) x GROUP BY a`, want)
	exec(fmt.Sprintf(`UPDATE address_stats SET is_contract = true WHERE address IN (SELECT %s FROM generate_series(0, 49) c)`, rbContractOf("c")))
	// The 50 named contracts spread over the history, and one contract per
	// creation transaction (about 1% of them, to_address NULL), at its block.
	exec(fmt.Sprintf(`INSERT INTO contracts(address,bytecode,creator,creation_tx,block_number,is_verified)
		SELECT %s, '0x6080', %s, '0x' || md5('t' || c) || md5('u' || c), 1 + c * ($1 / 50), c %% 2 = 0 FROM generate_series(0, 49) c`, rbContractOf("c"), rbEOAOf("1")), want)
	exec(`INSERT INTO contracts(address,bytecode,creator,creation_tx,block_number,is_verified)
		SELECT '0xcd' || substr(hash, 3, 38), '0x6080', from_address, hash, block_number, block_number % 3 = 0 FROM transactions WHERE to_address IS NULL`)
	exec(fmt.Sprintf(`INSERT INTO tokens(address,symbol,name,decimals,token_type,total_supply,holder_count,transfer_count,block_number)
		SELECT %s, 'T' || c, 'Token ' || c, 18, CASE WHEN c = 5 THEN 'ERC721' ELSE 'ERC20' END, 1000000000,
		       CASE WHEN c = 0 THEN 50000 WHEN c = 5 THEN 20000 ELSE 1000 END, $1 / 125, 1 + c * ($2 / 6)
		FROM generate_series(0, 5) c`, rbContractOf("c")), want*int64(readBenchTxsPerBlock), want)
	exec(fmt.Sprintf(`INSERT INTO token_balances_current(token_address,address,balance,block_number)
		SELECT %s, %s, 1 + (hashint8(j) & 2147483647) %% 1000000, 1 FROM generate_series(0, 49999) j`, rbContractOf("0"), rbEOAOf("j")))
	exec(fmt.Sprintf(`INSERT INTO token_balances_current(token_address,address,balance,block_number)
		SELECT %s, %s, 1 + j, 1 FROM generate_series(1, 4) c, generate_series(0, 999) j`, rbContractOf("c"), rbEOAOf("j * 13")))
	exec(fmt.Sprintf(`INSERT INTO nft_tokens(token_address,token_id,owner,block_number)
		SELECT %s, j, %s, 1 FROM generate_series(1, 20000) j`, rbContractOf("5"), rbEOAOf("j % 5000")))
	exec(`INSERT INTO daily_stats(date,total_blocks,total_transactions,total_gas_used,avg_gas_price,successful_txs,failed_txs,active_addresses,new_addresses,avg_block_time,avg_block_size,new_contracts,token_transfer_count,cumulative_transactions,cumulative_addresses,cumulative_contracts)
		SELECT day, count(*), sum(transaction_count), sum(gas_used), 1500000000, sum(transaction_count) * 49 / 50, sum(transaction_count) / 50,
		       sum(transaction_count) / 3, sum(transaction_count) / 30, 2, 1000, 0, sum(transaction_count) / 25,
		       sum(sum(transaction_count)) OVER (ORDER BY day), sum(sum(transaction_count) / 30) OVER (ORDER BY day), 50
		FROM (SELECT (to_timestamp(timestamp) AT TIME ZONE 'UTC')::date AS day, transaction_count, gas_used FROM blocks WHERE number > 0) b
		GROUP BY day`)
	exec(`INSERT INTO chain_counters(name, count) VALUES
		('blocks_total', $1 + 1), ('transactions_total', $2), ('addresses_total', (SELECT count(*) FROM address_stats)), ('tokens_total', 6)`,
		want, want*int64(readBenchTxsPerBlock))
	exec(`UPDATE indexer_block_coverage SET highest = $1, revision = gen_random_uuid() WHERE id = 1`, want)
	exec(`ANALYZE`)
	var partitions int
	_ = d.pool.QueryRow(ctx, `SELECT count(*) FROM pg_inherits WHERE inhparent = 'transactions'::regclass`).Scan(&partitions)
	var size int64
	_ = d.pool.QueryRow(ctx, `SELECT pg_database_size(current_database())`).Scan(&size)
	t.Logf("seeded to block %d (%d transactions, %d transaction partitions, %d MiB) in %s",
		want, want*int64(readBenchTxsPerBlock), partitions, size>>20, time.Since(start).Round(time.Second))
}
