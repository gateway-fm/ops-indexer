package indexerv2

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	pb "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

const (
	maxHistoryBuckets = 1000
	// maxHistoryRows bounds the matching transactions one SQL-decided history
	// filter counts. Past it the read fails with COUNT_BUDGET_EXCEEDED instead
	// of growing with the chain. A Go-matched filter keeps the row scan's own
	// budget.
	maxHistoryRows = 250_000
	// maxHourBlockRows bounds the blocks an unfiltered HOUR window reads, one
	// row each: the 168 hours of the V1 hourly read on a chain of 2 blocks per
	// second (1,209,600 blocks), with a fifth of headroom.
	maxHourBlockRows = 1_500_000
	// mondayOffset aligns WEEK buckets to Monday 00:00 UTC: the epoch was a
	// Thursday, and 1970-01-05 the first Monday.
	mondayOffset = 4 * 86400
	daySeconds   = 86400
)

func bucketGeometry(b pb.TimeBucket) (width, offset uint64, ok bool) {
	switch b {
	case pb.TimeBucket_TIME_BUCKET_HOUR:
		return 3600, 0, true
	case pb.TimeBucket_TIME_BUCKET_DAY:
		return 86400, 0, true
	case pb.TimeBucket_TIME_BUCKET_WEEK:
		return 7 * 86400, mondayOffset, true
	}
	return 0, 0, false
}

// GetTransactionHistory returns per-bucket transaction counts over a time
// window, with buckets past the anchor left out.
//
// Unfiltered DAY and WEEK buckets come from the ingest-maintained daily
// statistics: whole UTC days, CURRENT, also for pruned days, and a fixed
// number of rows per bucket. Everything else is an exact SNAPSHOT count: the
// window maps to one contiguous block range (block timestamps never
// decrease), and the exact-aggregate rules apply to it, so a window that may
// include pruned blocks is HISTORY_PRUNED and one that may include blocks
// below the index run is INDEXER_BEHIND; neither is clipped. Such a count
// reads at most historyRowBudget rows, or the row scan's budget for a
// Go-matched filter, and fails with COUNT_BUDGET_EXCEEDED past it. A filter
// no transaction can match (txMatchesNothing) counts zero without a read.
func (s *Service) GetTransactionHistory(ctx context.Context, r *pb.GetTransactionHistoryRequest) (*pb.GetTransactionHistoryResponse, error) {
	if e := validateMessage(r); e != nil {
		return nil, e
	}
	width, offset, ok := bucketGeometry(r.Bucket)
	t := r.TimeRange
	if !ok || t == nil || t.FromTimestamp == nil || t.ToTimestamp == nil || validateRange(nil, t) != nil || *t.FromTimestamp < offset {
		return nil, invalid("INVALID_FILTER")
	}
	if e := validateTx(r.Filter); e != nil {
		return nil, e
	}
	if r.Filter.GetBlockRange() != nil || r.Filter.GetTimeRange() != nil {
		return nil, invalid("INVALID_FILTER")
	}
	from, to := *t.FromTimestamp, *t.ToTimestamp
	start := func(ts uint64) uint64 { return (ts-offset)/width*width + offset }
	v, e := s.begin(ctx, r, r.Read, nil)
	if e != nil {
		return nil, e
	}
	defer v.close()
	to = min(to, v.anchorTime)
	if from <= to && (start(to)-start(from))/width+1 > maxHistoryBuckets {
		return nil, invalid("INVALID_FILTER")
	}
	consistency := pb.Consistency_CONSISTENCY_SNAPSHOT
	counts := map[uint64]uint64{}
	switch {
	case from > to:
	case r.Filter == nil && r.Bucket != pb.TimeBucket_TIME_BUCKET_HOUR:
		consistency = pb.Consistency_CONSISTENCY_CURRENT
		if counts, e = v.dailyHistory(from, to, width, offset); e != nil {
			return nil, e
		}
	default:
		if e = v.provesWindowStart(from); e != nil {
			return nil, e
		}
		first, last, found, e := v.windowBlocks(from, to)
		if e != nil {
			return nil, e
		}
		if found {
			if counts, e = v.countHistory(r.Filter, first, last, from, to, width, offset, historyRowBudget(r.Filter)); e != nil {
				return nil, e
			}
		}
	}
	out := &pb.GetTransactionHistoryResponse{Page: v.page(consistency)}
	if from <= to {
		for b := start(from); b <= start(to); b += width {
			out.Buckets = append(out.Buckets, &pb.HistoryBucket{StartTimestamp: b, TransactionCount: counts[b]})
		}
	}
	if e = v.commit(); e != nil {
		return nil, e
	}
	return out, nil
}

// provesWindowStart checks that no block missing from the retained run can
// have a timestamp at or after from. The block before the run's first retained
// block F is either the newest pruned block, whose timestamp prune_state
// records, or an unindexed block, whose timestamp is at most F's. A pinned run
// floor can lie below the retention watermark, so F is the higher of the two.
func (v *snapshot) provesWindowStart(from uint64) error {
	f := max(v.runFloor, v.history)
	if f == 0 {
		return nil
	}
	if v.history > 0 && f == v.history {
		if v.prunedTime < from {
			return nil
		}
		return v.pruned()
	}
	var ts int64
	if e := v.tx.QueryRow(v.ctx, `SELECT timestamp FROM blocks WHERE number=$1`, int64(f)).Scan(&ts); e != nil {
		if errors.Is(e, pgx.ErrNoRows) {
			return dataError()
		}
		return mapError(v.ctx, e)
	}
	if ts >= 0 && uint64(ts) < from {
		return nil
	}
	return failure(codes.Unavailable, "INDEXER_BEHIND")
}

// windowBlocks finds the first and last retained blocks at or below the
// anchor whose timestamps fall in [from, to]. Each is one probe of the
// timestamp index.
func (v *snapshot) windowBlocks(from, to uint64) (first, last uint64, found bool, err error) {
	lo, hi := int64(max(v.runFloor, v.history)), int64(v.anchor.BlockNumber)
	var a, b int64
	e := v.tx.QueryRow(v.ctx, `SELECT number FROM blocks WHERE timestamp>=$1 AND number BETWEEN $2 AND $3 ORDER BY timestamp, number LIMIT 1`, int64(from), lo, hi).Scan(&a)
	if errors.Is(e, pgx.ErrNoRows) {
		return 0, 0, false, nil
	}
	if e != nil {
		return 0, 0, false, mapError(v.ctx, e)
	}
	e = v.tx.QueryRow(v.ctx, `SELECT number FROM blocks WHERE timestamp<=$1 AND number BETWEEN $2 AND $3 ORDER BY timestamp DESC, number DESC LIMIT 1`, int64(to), lo, hi).Scan(&b)
	if errors.Is(e, pgx.ErrNoRows) {
		return 0, 0, false, nil
	}
	if e != nil {
		return 0, 0, false, mapError(v.ctx, e)
	}
	if a < 0 || b < 0 {
		return 0, 0, false, dataError()
	}
	if a > b {
		return 0, 0, false, nil
	}
	return uint64(a), uint64(b), true, nil
}

// historySQLExact reports whether PostgreSQL decides every predicate of f
// exactly. any_party admits contract creations in SQL and destinations and
// transaction types are matched in Go, so those take the bounded scan.
func historySQLExact(f *pb.TransactionFilter) bool {
	return f.AnyParty == nil && f.Destinations == nil && f.TransactionTypes == nil
}

// dailyHistory sums the stored daily rows from the day containing from
// through the day containing to into buckets: whole days, the first one
// included, for DAY and WEEK alike, and no day before from's even when its
// bucket starts earlier. A bucket spans whole days, so it reads at most seven
// rows.
func (v *snapshot) dailyHistory(from, to, width, offset uint64) (map[uint64]uint64, error) {
	day := func(ts uint64) time.Time { return time.Unix(int64(ts/daySeconds*daySeconds), 0).UTC() }
	rows, e := v.tx.Query(v.ctx, `SELECT date, total_transactions FROM daily_stats WHERE date BETWEEN $1 AND $2`, day(from), day(to))
	if e != nil {
		return nil, countError(v.ctx, e)
	}
	defer rows.Close()
	counts := map[uint64]uint64{}
	for rows.Next() {
		var date time.Time
		var n int32
		if e = rows.Scan(&date, &n); e != nil {
			return nil, countError(v.ctx, e)
		}
		ts := date.Unix()
		if n < 0 || ts < int64(offset) {
			return nil, dataError()
		}
		counts[(uint64(ts)-offset)/width*width+offset] += uint64(n)
	}
	rows.Close()
	if e = rows.Err(); e != nil {
		return nil, countError(v.ctx, e)
	}
	return counts, nil
}

// countHistory counts transactions of blocks first..last whose timestamps
// fall in [from, to], per bucket. It examines at most budget rows in SQL; a
// filter SQL cannot decide exactly takes the row scan, with its own budget.
func (v *snapshot) countHistory(f *pb.TransactionFilter, first, last, from, to, width, offset uint64, budget int) (map[uint64]uint64, error) {
	counts := map[uint64]uint64{}
	if txMatchesNothing(f) {
		return counts, nil
	}
	if f != nil && !historySQLExact(f) {
		windowed := proto.Clone(f).(*pb.TransactionFilter)
		windowed.TimeRange = &pb.TimeRange{FromTimestamp: &from, ToTimestamp: &to}
		// The matcher counts each matching transaction into its bucket and
		// keeps none: a count is not charged the response size of the rows
		// it reads, only the scan's row budget.
		q := query{family: "transactions", aggregate: true, consistency: pb.Consistency_CONSISTENCY_SNAPSHOT,
			blocks: &pb.BlockRange{FromBlock: &first, ToBlock: &last},
			match: func(m proto.Message) bool {
				if t := m.(*pb.Transaction); matchesTx(windowed, t) {
					counts[(t.BlockTimestamp-offset)/width*width+offset]++
				}
				return false
			}}
		q.where, q.args = txSourceWhere(f)
		if _, _, e := v.scan(q, true); e != nil {
			if statusResource(e) {
				return nil, failureCount()
			}
			return nil, e
		}
		return counts, nil
	}
	// The inner LIMIT stops the read one row past the budget; the outer
	// count(*) tells whether it was reached.
	args := []any{int64(first), int64(last), int64(from), int64(to), int64(width), int64(offset), int64(budget) + 1}
	var sql string
	if f == nil {
		sql = `SELECT ((x.ts-$6)/$5)*$5+$6, COALESCE(sum(x.n),0)::bigint, count(*) FROM (SELECT b.timestamp AS ts, b.transaction_count AS n FROM blocks b
 WHERE b.number BETWEEN $1 AND $2 AND b.timestamp BETWEEN $3 AND $4 LIMIT $7) x GROUP BY 1`
	} else {
		where, extra := txSourceWhere(f)
		for i := range extra {
			where = strings.ReplaceAll(where, fmt.Sprintf("@%d@", i+1), fmt.Sprintf("$%d", i+len(args)+1))
		}
		if where == "" {
			where = "TRUE"
		}
		args = append(args, extra...)
		sql = `SELECT ((x.ts-$6)/$5)*$5+$6, count(*), count(*) FROM (SELECT b.timestamp AS ts FROM transactions r JOIN blocks b ON b.number=r.block_number
 WHERE r.block_number BETWEEN $1 AND $2 AND b.timestamp BETWEEN $3 AND $4 AND (` + where + `) LIMIT $7) x GROUP BY 1`
	}
	rows, e := v.tx.Query(v.ctx, sql, args...)
	if e != nil {
		return nil, countError(v.ctx, e)
	}
	defer rows.Close()
	examined := int64(0)
	for rows.Next() {
		var bucket, n, read int64
		if e = rows.Scan(&bucket, &n, &read); e != nil {
			return nil, countError(v.ctx, e)
		}
		if bucket < 0 || n < 0 || read < 0 {
			return nil, dataError()
		}
		counts[uint64(bucket)] += uint64(n)
		examined += read
	}
	rows.Close()
	if e = rows.Err(); e != nil {
		return nil, countError(v.ctx, e)
	}
	if examined > int64(budget) {
		return nil, failureCount()
	}
	return counts, nil
}

// historyRowBudget is the rows countHistory may examine for f: the blocks of
// an unfiltered (HOUR) window, else the matching transactions.
func historyRowBudget(f *pb.TransactionFilter) int {
	if f == nil {
		return maxHourBlockRows
	}
	return maxHistoryRows
}
