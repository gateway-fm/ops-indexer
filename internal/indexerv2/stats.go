package indexerv2

import (
	"context"
	"errors"
	"math"
	"time"

	pb "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
	"github.com/jackc/pgx/v5"
)

// Bounds of the statistics reads. Each statement reads a fixed number of rows,
// independent of the size of the tables behind it.
const (
	maxDailyStatsDays  = 3660
	maxGasSample       = 10000
	blockTimeSampleMax = 100
)

// GetChainStats returns the ingest-maintained network counters. They count
// pruned history too and are CURRENT, not anchored. The average block time is
// taken over the newest (at most 100) retained blocks at the anchor.
func (s *Service) GetChainStats(ctx context.Context, r *pb.GetChainStatsRequest) (*pb.GetChainStatsResponse, error) {
	v, e := s.begin(ctx, r, r.GetRead(), nil)
	if e != nil {
		return nil, e
	}
	defer v.close()
	var blocks, transactions, addressCount, tokens int64
	var average *float64
	e = v.tx.QueryRow(v.ctx, `SELECT
 COALESCE((SELECT count FROM chain_counters WHERE name='blocks_total'),0),
 COALESCE((SELECT count FROM chain_counters WHERE name='transactions_total'),0),
 COALESCE((SELECT count FROM chain_counters WHERE name='addresses_total'),0),
 COALESCE((SELECT count FROM chain_counters WHERE name='tokens_total'),0),
 (SELECT CASE WHEN count(*)>1 THEN (max(x.timestamp)-min(x.timestamp))::float8/(count(*)-1) END
  FROM (SELECT timestamp FROM blocks WHERE number BETWEEN $1 AND $2 ORDER BY number DESC LIMIT $3) x)`,
		int64(max(v.runFloor, v.history)), int64(v.anchor.BlockNumber), blockTimeSampleMax).Scan(&blocks, &transactions, &addressCount, &tokens, &average)
	if e != nil {
		return nil, mapError(v.ctx, e)
	}
	if blocks < 0 || transactions < 0 || addressCount < 0 || tokens < 0 || average != nil && (*average < 0 || math.IsNaN(*average) || math.IsInf(*average, 0)) {
		return nil, dataError()
	}
	out := &pb.GetChainStatsResponse{Page: v.page(pb.Consistency_CONSISTENCY_CURRENT), TotalBlocks: uint64(blocks), TotalTransactions: uint64(transactions), TotalAddresses: uint64(addressCount), TotalTokens: uint64(tokens), AverageBlockTime: average, StatsComplete: true}
	var through int64
	var complete, balancesPending bool
	e = v.tx.QueryRow(v.ctx, `SELECT through, completed_at IS NOT NULL, EXISTS (SELECT 1 FROM stats_backfill_balance_keys) FROM stats_backfill WHERE id=1`).Scan(&through, &complete, &balancesPending)
	switch {
	case errors.Is(e, pgx.ErrNoRows):
	case e != nil:
		return nil, mapError(v.ctx, e)
	default:
		// through is -1 until the backfill has counted its first block.
		if through >= 0 {
			n := uint64(through)
			out.StatsBackfilledThroughBlock = &n
		}
		out.StatsComplete = complete && !balancesPending
	}
	if e = v.commit(); e != nil {
		return nil, e
	}
	return out, nil
}

// GetDailyStats returns the ingest-maintained daily rows between two inclusive
// UTC dates. Days without a row are absent; today's row is still growing.
func (s *Service) GetDailyStats(ctx context.Context, r *pb.GetDailyStatsRequest) (*pb.GetDailyStatsResponse, error) {
	if e := validateMessage(r); e != nil {
		return nil, e
	}
	from, ok1 := utcDate(r.FromDate)
	to, ok2 := utcDate(r.ToDate)
	if !ok1 || !ok2 || to.Before(from) || int(to.Sub(from).Hours()/24)+1 > maxDailyStatsDays {
		return nil, invalid("INVALID_FILTER")
	}
	v, e := s.begin(ctx, r, r.Read, nil)
	if e != nil {
		return nil, e
	}
	defer v.close()
	rows, e := v.tx.Query(v.ctx, `SELECT date, total_blocks, total_transactions, total_gas_used, avg_gas_price::text,
 successful_txs, failed_txs, active_addresses, new_addresses, avg_block_time, avg_block_size,
 new_contracts, token_transfer_count, cumulative_transactions, cumulative_addresses, cumulative_contracts
 FROM daily_stats WHERE date BETWEEN $1 AND $2 ORDER BY date`, from, to)
	if e != nil {
		return nil, mapError(v.ctx, e)
	}
	out := &pb.GetDailyStatsResponse{Page: v.page(pb.Consistency_CONSISTENCY_CURRENT)}
	for rows.Next() {
		var date time.Time
		var blocks, transactions, successful, failed, active, added, contracts, transfers int32
		var gas, size, cumulativeTx, cumulativeAddresses, cumulativeContracts int64
		var price string
		var blockTime float64
		if e = rows.Scan(&date, &blocks, &transactions, &gas, &price, &successful, &failed, &active, &added, &blockTime, &size, &contracts, &transfers, &cumulativeTx, &cumulativeAddresses, &cumulativeContracts); e != nil {
			rows.Close()
			return nil, mapError(v.ctx, e)
		}
		for _, n := range []int64{int64(blocks), int64(transactions), gas, int64(successful), int64(failed), int64(active), int64(added), size, int64(contracts), int64(transfers), cumulativeTx, cumulativeAddresses, cumulativeContracts} {
			if n < 0 {
				rows.Close()
				return nil, dataError()
			}
		}
		if !canonicalUint256(price) || blockTime < 0 || math.IsNaN(blockTime) || math.IsInf(blockTime, 0) {
			rows.Close()
			return nil, dataError()
		}
		out.Days = append(out.Days, &pb.DailyStats{Date: date.Format(time.DateOnly), TotalBlocks: uint64(blocks), TotalTransactions: uint64(transactions), TotalGasUsed: uint64(gas), AverageGasPrice: price,
			SuccessfulTransactions: uint64(successful), FailedTransactions: uint64(failed), ActiveAddresses: uint64(active), NewAddresses: uint64(added), AverageBlockTime: blockTime, AverageBlockSize: uint64(size),
			NewContracts: uint64(contracts), TokenTransferCount: uint64(transfers), CumulativeTransactions: uint64(cumulativeTx), CumulativeAddresses: uint64(cumulativeAddresses), CumulativeContracts: uint64(cumulativeContracts)})
	}
	rows.Close()
	if e = rows.Err(); e != nil {
		return nil, mapError(v.ctx, e)
	}
	if e = v.commit(); e != nil {
		return nil, e
	}
	return out, nil
}

// utcDate parses a canonical YYYY-MM-DD date.
func utcDate(s string) (time.Time, bool) {
	t, e := time.Parse(time.DateOnly, s)
	return t, e == nil && t.Format(time.DateOnly) == s
}

// GetGasPrices takes percentiles 25/50/75 of the non-zero gas prices among
// the newest sample_size retained transactions at the anchor. The sample is
// the newest rows first, then zero prices are dropped, so a chain of mostly
// zero-price transactions reads sample_size rows, never the whole table.
// percentile_disc returns stored values, so quantities stay lossless.
func (s *Service) GetGasPrices(ctx context.Context, r *pb.GetGasPricesRequest) (*pb.GetGasPricesResponse, error) {
	if e := validateMessage(r); e != nil {
		return nil, e
	}
	n := r.SampleSize
	if n == 0 || n > maxGasSample {
		n = maxGasSample
	}
	v, e := s.begin(ctx, r, r.Read, nil)
	if e != nil {
		return nil, e
	}
	defer v.close()
	out := &pb.GetGasPricesResponse{Page: v.page(pb.Consistency_CONSISTENCY_SNAPSHOT)}
	var sampled int64
	e = v.tx.QueryRow(v.ctx, `SELECT
 (percentile_disc(0.25) WITHIN GROUP (ORDER BY x.gas_price))::text,
 (percentile_disc(0.5) WITHIN GROUP (ORDER BY x.gas_price))::text,
 (percentile_disc(0.75) WITHIN GROUP (ORDER BY x.gas_price))::text,
 count(*)
 FROM (SELECT r.gas_price FROM transactions r WHERE r.block_number BETWEEN $1 AND $2 ORDER BY r.block_number DESC, r.tx_index DESC LIMIT $3) x
 WHERE x.gas_price>0`, int64(max(v.runFloor, v.history)), int64(v.anchor.BlockNumber), int64(n)).Scan(&out.Slow, &out.Normal, &out.Fast, &sampled)
	if e != nil {
		return nil, mapError(v.ctx, e)
	}
	e = v.tx.QueryRow(v.ctx, `SELECT base_fee_per_gas::text FROM blocks WHERE number=$1`, int64(v.anchor.BlockNumber)).Scan(&out.BaseFeePerGas)
	if errors.Is(e, pgx.ErrNoRows) {
		return nil, dataError()
	}
	if e != nil {
		return nil, mapError(v.ctx, e)
	}
	for _, q := range []*string{out.Slow, out.Normal, out.Fast, out.BaseFeePerGas} {
		if q != nil && !canonicalUint256(*q) {
			return nil, dataError()
		}
	}
	if sampled < 0 {
		return nil, dataError()
	}
	out.SampledPrices = uint64(sampled)
	if e = v.commit(); e != nil {
		return nil, e
	}
	return out, nil
}
