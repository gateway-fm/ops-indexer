package db

import (
	"context"
	"fmt"
	"math"
	"strconv"

	"github.com/gateway-fm/chain-indexer/internal/types"
	"github.com/jackc/pgx/v5"
)

// All optional filters are combined with AND, including the legacy address
// transfer-participant rule. Ranges retain V1's half-open upper bound.
type V1TransactionFilter struct {
	Address, Direction, Hash string
	Block                    *uint64
	From, To                 uint64
	TimeFrom, TimeTo         *int64
	CategoryMask             int16
	Status                   *int
	GlobalTotal              bool
	RetainedTotal            bool
}

// v1TxColumns are the columns the V1 transaction lists read.
const v1TxColumns = `t.hash,t.block_number,t.block_timestamp,t.tx_index,t.from_address,t.to_address,t.value::text,t.gas_used,t.gas_price,t.gas_limit,t.max_fee_per_gas,t.max_priority_fee_per_gas,t.nonce,t.tx_type,t.input_data,t.status,t.error,t.revert_reason,t.created_at,t.categories`

// v1TxFeedOrder is the V1 transaction feed order, newest first. The hash
// tiebreak compares in the C collation so idx_v2_transactions_seek serves the
// order and the cursor seek. (block_number, tx_index) identifies a
// transaction, so the tiebreak never decides the order, and hashes are
// lowercase hex, which sorts the same in every collation.
var v1TxFeedOrder = []v1Order{v1Desc("t.block_number", "bigint"), v1Desc("t.tx_index", "int"), v1Desc(`t.hash COLLATE "C"`, "text")}

// v1TxInBlockOrder orders the transactions of one block: the same index read
// backwards.
var v1TxInBlockOrder = []v1Order{v1Asc("t.tx_index", "int"), v1Asc(`t.hash COLLATE "C"`, "text")}

func (d *DB) V1Transactions(ctx context.Context, f V1TransactionFilter, p V1PageInput) (V1PageResult[types.Transaction], error) {
	q := v1Query[types.Transaction]{columns: v1TxColumns, from: "transactions t", history: "t.block_number", order: v1TxFeedOrder, scan: scanTransactionsWithCategories, key: func(t types.Transaction) []string { return []string{v1U(t.BlockNumber), v1I(t.TxIndex), t.Hash} }, block: func(t types.Transaction) uint64 { return t.BlockNumber }}
	q.skipTotal = !f.GlobalTotal && !f.RetainedTotal
	if len(d.HiddenTxTypes) > 0 {
		q.add("NOT(t.tx_type=ANY($%d::int[]))", d.HiddenTxTypes)
	}
	q.blockRange(f.From, f.To)
	if f.Address != "" {
		switch f.Direction {
		case "from":
			q.add("t.from_address=$%d", f.Address)
		case "to":
			q.add("t.to_address=$%d", f.Address)
		default:
			q.args = append(q.args, f.Address)
			n := len(q.args)
			q.conditions = append(q.conditions, fmtV1AddressTx(n))
		}
	}
	if f.Block != nil {
		q.add("t.block_number=$%d", *f.Block)
		q.lower = *f.Block
		q.upper = *f.Block + 1
		q.order = v1TxInBlockOrder
		q.key = func(t types.Transaction) []string { return []string{v1I(t.TxIndex), t.Hash} }
	}
	if f.Hash != "" {
		q.blockHash = f.Hash
		q.add("EXISTS(SELECT 1 FROM blocks b WHERE b.hash=$%d AND b.number=t.block_number)", f.Hash)
		q.order = v1TxInBlockOrder
		q.key = func(t types.Transaction) []string { return []string{v1I(t.TxIndex), t.Hash} }
	}
	if f.TimeFrom != nil {
		q.add("t.block_timestamp>=$%d", *f.TimeFrom)
	}
	if f.TimeTo != nil {
		q.add("t.block_timestamp<$%d", *f.TimeTo)
	}
	if f.Status != nil {
		q.add("t.status=$%d", *f.Status)
	}
	if f.CategoryMask != 0 {
		q.add("(t.categories & $%d::smallint)<>0", f.CategoryMask)
	}
	if f.GlobalTotal && len(d.HiddenTxTypes) == 0 {
		q.total = `SELECT COALESCE((SELECT count FROM chain_counters WHERE name='transactions_total'),(SELECT count(*) FROM transactions WHERE block_number>=history_from()))`
	}
	// The plain address feed (both directions, no other row filter) reads
	// through the address indexes: the OR with the transfer EXISTS above would
	// walk the whole transaction index newest first and filter every row.
	if d.v1AddressFeedIndexed(f) {
		address := f.Address
		q.fetch = func(lower, upper uint64, key []string, limit int) (string, []any, error) {
			block, index := int64(math.MaxInt64), int64(0)
			if upper > 0 {
				block = int64(upper)
			}
			if len(key) > 0 {
				if len(key) != 3 {
					return "", nil, ErrV1Cursor
				}
				b, errB := strconv.ParseInt(key[0], 10, 64)
				i, errI := strconv.ParseInt(key[1], 10, 32)
				if errB != nil || errI != nil || b < 0 || i < 0 {
					return "", nil, ErrV1Cursor
				}
				// tx_index is unique within a block, so (block, tx_index) is the
				// whole position; the hash only breaks ties that cannot occur.
				block, index = b, i
			}
			return v1AddressFeedQuery, []any{address, block, index, limit, int64(lower)}, nil
		}
	}
	return v1Read(ctx, d, q, p)
}

// v1AddressFeedIndexed reports whether f is the plain address feed: both
// directions and no row filter besides the block range, so the per-branch
// limits of v1AddressFeedQuery are exact.
func (d *DB) v1AddressFeedIndexed(f V1TransactionFilter) bool {
	return f.Address != "" && f.Direction != "from" && f.Direction != "to" && f.Block == nil && f.Hash == "" &&
		f.TimeFrom == nil && f.TimeTo == nil && f.Status == nil && f.CategoryMask == 0 && len(d.HiddenTxTypes) == 0
}

// v1AddressFeedQuery is the address feed of GetTransactionsByAddress
// (addressTransactionsQuery: the sender branch, the recipient branch and the
// transactions the address takes part in only through its own transfers, each
// ordered and limited on its own index) with V1's lower block ($5, the
// history floor or the range start), the categories column and the V1 order.
// $2/$3 is the exclusive (block_number, tx_index) position and $4 the limit.
const v1AddressFeedQuery = `
	WITH RECURSIVE transfer_blocks(block_number, depth) AS (
		SELECT $2::bigint, 0::bigint
		UNION ALL
		SELECT below.block_number, walked.depth + 1
		FROM transfer_blocks walked
		CROSS JOIN LATERAL (
			(SELECT tt.block_number FROM token_transfers tt
			 WHERE tt.from_address = $1 AND tt.block_number < walked.block_number AND tt.block_number >= $5
			 ORDER BY tt.block_number DESC LIMIT 1)
			UNION ALL
			(SELECT tt.block_number FROM token_transfers tt
			 WHERE tt.to_address = $1 AND tt.block_number < walked.block_number AND tt.block_number >= $5
			 ORDER BY tt.block_number DESC LIMIT 1)
			ORDER BY block_number DESC LIMIT 1
		) below
		WHERE walked.depth < $4
	),
	transfer_txs AS (
		SELECT DISTINCT tt.tx_hash, tt.block_number FROM token_transfers tt
		WHERE (tt.from_address = $1 OR tt.to_address = $1)
		  AND tt.block_number BETWEEN greatest((SELECT min(block_number) FROM transfer_blocks), $5) AND $2
	),
	page_transfer_txs AS (
		SELECT tx_hash, block_number FROM (
			SELECT tx_hash, block_number,
				count(*) FILTER (WHERE block_number < $2)
					OVER (ORDER BY block_number DESC RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS txs_in_newer_blocks
			FROM transfer_txs
		) ranked
		WHERE txs_in_newer_blocks < $4
	)
	SELECT * FROM (
		(SELECT ` + v1AddressFeedCols + ` FROM transactions t
		 WHERE t.from_address = $1 AND (t.block_number, t.tx_index) < ($2, $3) AND t.block_number >= $5
		 ORDER BY t.block_number DESC, t.tx_index DESC LIMIT $4)
		UNION
		(SELECT ` + v1AddressFeedCols + ` FROM transactions t
		 WHERE t.to_address = $1 AND (t.block_number, t.tx_index) < ($2, $3) AND t.block_number >= $5
		 ORDER BY t.block_number DESC, t.tx_index DESC LIMIT $4)
		UNION
		(SELECT t.* FROM page_transfer_txs c
		 CROSS JOIN LATERAL (
			SELECT ` + v1AddressFeedCols + ` FROM transactions t
			WHERE t.hash = c.tx_hash AND t.block_number = c.block_number LIMIT 1
		 ) t
		 WHERE (t.block_number, t.tx_index) < ($2, $3) AND t.block_number >= $5
		 ORDER BY t.block_number DESC, t.tx_index DESC LIMIT $4)
	) t
	ORDER BY t.block_number DESC, t.tx_index DESC, t.hash COLLATE "C" DESC LIMIT $4`

const v1AddressFeedCols = `t.hash,t.block_number,t.block_timestamp,t.tx_index,t.from_address,t.to_address,t.value::text,t.gas_used,t.gas_price,t.gas_limit,t.max_fee_per_gas,t.max_priority_fee_per_gas,t.nonce,t.tx_type,t.input_data,t.status,t.error,t.revert_reason,t.created_at,t.categories`

func fmtV1AddressTx(n int) string {
	return fmt.Sprintf(`(t.from_address=$%d OR t.to_address=$%d OR EXISTS(SELECT 1 FROM token_transfers tt WHERE tt.block_number=t.block_number AND tt.tx_hash=t.hash AND (tt.from_address=$%d OR tt.to_address=$%d)))`, n, n, n, n)
}

type V1LogFilter struct {
	TxHash, Address, Topic string
	From, To               uint64
}

func (d *DB) V1Logs(ctx context.Context, f V1LogFilter, p V1PageInput) (V1PageResult[types.Log], error) {
	q := v1Query[types.Log]{columns: `id,tx_hash,log_index,address,topic0,topic1,topic2,topic3,data,block_number,timestamp,removed`, from: "logs", history: "block_number", order: []v1Order{v1Desc("block_number", "bigint"), v1Desc("log_index", "int"), v1Desc("tx_hash", "text"), v1Desc("id", "bigint")}, scan: scanLogs, key: func(t types.Log) []string {
		return []string{v1U(t.BlockNumber), v1I(t.LogIndex), t.TxHash, v1I64(t.ID)}
	}, block: func(t types.Log) uint64 { return t.BlockNumber }}
	q.blockRange(f.From, f.To)
	if f.TxHash != "" {
		q.add("tx_hash=$%d", f.TxHash)
		q.txHash = f.TxHash
		q.order = []v1Order{v1Asc("log_index", "int"), v1Asc("id", "bigint")}
		q.key = func(t types.Log) []string { return []string{v1I(t.LogIndex), v1I64(t.ID)} }
	}
	if f.Address != "" {
		q.add("address=$%d", f.Address)
	}
	if f.Topic != "" {
		q.add("topic0=$%d", f.Topic)
	}
	return v1Read(ctx, d, q, p)
}

type V1TransferFilter struct {
	TxHash, Address, Token, TokenType string
	From, To                          uint64
	Cumulative                        bool
}

func (d *DB) V1Transfers(ctx context.Context, f V1TransferFilter, p V1PageInput) (V1PageResult[types.TokenTransfer], error) {
	q := v1Query[types.TokenTransfer]{columns: `id,tx_hash,log_index,token_address,from_address,to_address,value::text,block_number,timestamp,transfer_type,token_type,token_id,is_internal`, from: "token_transfers", history: "block_number", order: []v1Order{v1Desc("block_number", "bigint"), v1Desc("log_index", "int"), v1Desc("tx_hash", "text"), v1Desc("id", "bigint")}, scan: scanTokenTransfers, key: func(t types.TokenTransfer) []string {
		return []string{v1U(t.BlockNumber), v1I(t.LogIndex), t.TxHash, v1I64(t.ID)}
	}, block: func(t types.TokenTransfer) uint64 { return t.BlockNumber }}
	q.blockRange(f.From, f.To)
	if f.TxHash != "" {
		q.add("tx_hash=$%d", f.TxHash)
		q.txHash = f.TxHash
		q.order = []v1Order{v1Asc("log_index", "int"), v1Asc("id", "bigint")}
		q.key = func(t types.TokenTransfer) []string { return []string{v1I(t.LogIndex), v1I64(t.ID)} }
	}
	if f.Address != "" {
		q.args = append(q.args, f.Address)
		n := len(q.args)
		q.conditions = append(q.conditions, fmt.Sprintf("(from_address=$%d OR to_address=$%d)", n, n))
	}
	if f.Token != "" {
		q.add("token_address=$%d", f.Token)
	}
	if f.TokenType != "" {
		q.add("token_type=$%d", f.TokenType)
	}
	if f.Cumulative {
		switch {
		case f.Address != "" && f.Token == "" && f.TxHash == "" && f.From == 0 && f.To == 0:
			q.total = `SELECT COALESCE((SELECT token_transfer_count FROM address_stats WHERE address=$1),0)`
			q.totalArgs = []any{f.Address}
		case f.Token != "" && f.Address == "" && f.TxHash == "" && f.From == 0 && f.To == 0:
			q.total = `SELECT COALESCE((SELECT COALESCE(transfer_count,0) FROM tokens WHERE address=$1),(SELECT count(*) FROM token_transfers WHERE token_address=$1 AND block_number>=history_from()))`
			q.totalArgs = []any{f.Token}
		case f.Address == "" && f.Token == "" && f.TxHash == "" && f.TokenType == "":
			q.total = `SELECT COALESCE((SELECT count FROM chain_counters WHERE name='transfers_total'),(SELECT count(*) FROM token_transfers WHERE block_number>=history_from()))`
		}
	}
	return v1Read(ctx, d, q, p)
}

type V1InternalFilter struct {
	TxHash, Address, Hash string
	Block                 *uint64
}

func (d *DB) V1Internals(ctx context.Context, f V1InternalFilter, p V1PageInput) (V1PageResult[types.InternalTransaction], error) {
	q := v1Query[types.InternalTransaction]{columns: `id,tx_hash,block_number,trace_address,from_address,to_address,value::text,gas,gas_used,input,output,call_type,error,timestamp`, from: "internal_transactions", history: "block_number", order: []v1Order{v1Desc("block_number", "bigint"), v1Desc("id", "bigint"), v1Desc("tx_hash", "text"), v1Desc("trace_address", "text")}, scan: scanInternalTransactions, key: func(t types.InternalTransaction) []string {
		return []string{v1U(t.BlockNumber), v1I64(t.ID), t.TxHash, t.TraceAddress}
	}, block: func(t types.InternalTransaction) uint64 { return t.BlockNumber }}
	if f.TxHash != "" {
		q.add("tx_hash=$%d", f.TxHash)
		q.txHash = f.TxHash
		q.order = []v1Order{v1Asc("trace_address", "text"), v1Asc("tx_hash", "text"), v1Asc("id", "bigint")}
		q.key = func(t types.InternalTransaction) []string { return []string{t.TraceAddress, t.TxHash, v1I64(t.ID)} }
	}
	if f.Address != "" {
		q.args = append(q.args, f.Address)
		n := len(q.args)
		q.conditions = append(q.conditions, fmt.Sprintf("(from_address=$%d OR to_address=$%d)", n, n))
		if f.TxHash == "" && f.Block == nil && f.Hash == "" {
			q.total = `SELECT COALESCE((SELECT internal_tx_count FROM address_stats WHERE address=$1),0)`
			q.totalArgs = []any{f.Address}
		}
	}
	if f.Block != nil {
		q.add("block_number=$%d", *f.Block)
		q.lower = *f.Block
		q.upper = *f.Block + 1
		if f.TxHash == "" {
			q.order = []v1Order{v1Asc("id", "bigint"), v1Asc("tx_hash", "text"), v1Asc("trace_address", "text")}
			q.key = func(t types.InternalTransaction) []string { return []string{v1I64(t.ID), t.TxHash, t.TraceAddress} }
		}
	}
	if f.Hash != "" {
		q.blockHash = f.Hash
		q.add("EXISTS(SELECT 1 FROM blocks b WHERE b.hash=$%d AND b.number=internal_transactions.block_number)", f.Hash)
		if f.TxHash == "" {
			q.order = []v1Order{v1Asc("id", "bigint"), v1Asc("tx_hash", "text"), v1Asc("trace_address", "text")}
			q.key = func(t types.InternalTransaction) []string { return []string{v1I64(t.ID), t.TxHash, t.TraceAddress} }
		}
	}

	return v1Read(ctx, d, q, p)
}
func (d *DB) V1Blocks(ctx context.Context, before uint64, p V1PageInput) (V1PageResult[types.Block], error) {
	q := v1Query[types.Block]{columns: `number,hash,parent_hash,timestamp,gas_used,gas_limit,base_fee_per_gas,transaction_count,size,difficulty,total_difficulty,nonce,miner,extra_data,state_root,transactions_root,receipts_root,created_at`, from: "blocks", history: "number", order: []v1Order{v1Desc("number", "bigint")}, scan: func(rows pgx.Rows) ([]types.Block, error) {
		var out []types.Block
		for rows.Next() {
			var b types.Block
			if err := rows.Scan(&b.Number, &b.Hash, &b.ParentHash, &b.Timestamp, &b.GasUsed, &b.GasLimit, &b.BaseFeePerGas, &b.TransactionCount, &b.Size, &b.Difficulty, &b.TotalDifficulty, &b.Nonce, &b.Miner, &b.ExtraData, &b.StateRoot, &b.TransactionsRoot, &b.ReceiptsRoot, &b.CreatedAt); err != nil {
				return nil, err
			}
			out = append(out, b)
		}
		return out, rows.Err()
	}, key: func(b types.Block) []string { return []string{v1U(b.Number)} }, block: func(b types.Block) uint64 { return b.Number }}
	q.skipTotal = true
	q.blockRange(0, before)
	return v1Read(ctx, d, q, p)
}
