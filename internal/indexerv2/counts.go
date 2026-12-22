package indexerv2

import (
	"context"
	"fmt"
	"strings"

	pb "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
	"google.golang.org/protobuf/proto"
)

// count runs an exact count. prepare, when set, completes the query inside
// the count's own snapshot before the scan.
func (s *Service) count(ctx context.Context, r proto.Message, read *pb.ReadContext, q query, prepare func(*snapshot, *query) error) (*pb.CountResponse, error) {
	v, e := s.begin(ctx, r, read, nil)
	if e != nil {
		return nil, e
	}
	defer v.close()
	if prepare != nil {
		if e = prepare(v, &q); e != nil {
			return nil, countError(v.ctx, e)
		}
	}
	q.consistency = pb.Consistency_CONSISTENCY_SNAPSHOT
	q.aggregate = true
	rows, p, e := v.scan(q, true)
	if e != nil {
		return nil, countError(v.ctx, e)
	}
	out := &pb.CountResponse{Page: p, Count: uint64(len(rows))}
	if e = v.commit(); e != nil {
		return nil, e
	}
	return out, nil
}
func (s *Service) CountTransactions(ctx context.Context, r *pb.CountTransactionsRequest) (*pb.CountResponse, error) {
	if e := validateMessage(r); e != nil {
		return nil, e
	}
	if e := validateTx(r.Filter); e != nil {
		return nil, e
	}
	// These predicates are fully evaluated in PostgreSQL. Do not fetch and
	// decode thousands of transaction rows merely to count them.
	if f := r.GetFilter(); f.GetMatchAny() != nil && f.AnyParty == nil && f.TimeRange == nil && f.TransactionTypes == nil && f.Destinations == nil {
		return s.countTransactionsSQL(ctx, r)
	}
	q := query{family: "transactions", blocks: r.GetFilter().GetBlockRange(), times: r.GetFilter().GetTimeRange(), none: txMatchesNothing(r.Filter), match: func(m proto.Message) bool { return matchesTx(r.Filter, m.(*pb.Transaction)) }}
	q.where, q.branches, q.args = txSourceQuery(r.GetFilter())
	return s.count(ctx, r, r.Read, q, nil)
}
func (s *Service) countTransactionsSQL(ctx context.Context, r *pb.CountTransactionsRequest) (*pb.CountResponse, error) {
	v, err := s.begin(ctx, r, r.Read, nil)
	if err != nil {
		return nil, err
	}
	defer v.close()
	filter := r.GetFilter()
	blocks := filter.GetBlockRange()
	if v.effectiveRange != nil {
		blocks = v.effectiveRange
	}
	from, to, end, err := v.scope(blocks, nil, true)
	if err != nil {
		return nil, err
	}
	page := v.page(pb.Consistency_CONSISTENCY_SNAPSHOT)
	page.EndedAt = end
	out := &pb.CountResponse{Page: page}
	if v.emptyScope {
		page.EndedAt = pb.EndedAt_ENDED_AT_END_OF_RANGE
	} else if from <= to && !v.noMatch {
		where, args := txSourceWhere(filter)
		for i := range args {
			where = strings.ReplaceAll(where, fmt.Sprintf("@%d@", i+1), fmt.Sprintf("$%d", i+3))
		}
		sql := "SELECT count(*) FROM transactions r WHERE r.block_number BETWEEN $1 AND $2 AND (" + where + ")"
		if err := v.tx.QueryRow(v.ctx, sql, append([]any{int64(from), int64(to)}, args...)...).Scan(&out.Count); err != nil {
			return nil, countError(v.ctx, err)
		}
	}
	if err := v.commit(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Service) CountLogs(ctx context.Context, r *pb.CountLogsRequest) (*pb.CountResponse, error) {
	if e := validateMessage(r); e != nil {
		return nil, e
	}
	if e := validateLog(r.Filter); e != nil {
		return nil, e
	}
	q := query{family: "logs", blocks: r.GetFilter().GetBlockRange(), match: func(m proto.Message) bool { return matchesLog(r.Filter, m.(*pb.Log)) }}
	return s.count(ctx, r, r.Read, q, func(v *snapshot, q *query) (e error) {
		q.where, q.args, q.pinned, e = v.logQuery(r.GetFilter())
		return e
	})
}
func (s *Service) CountTokenTransfers(ctx context.Context, r *pb.CountTokenTransfersRequest) (*pb.CountResponse, error) {
	if e := validateMessage(r); e != nil {
		return nil, e
	}
	if e := validateTransfer(r.Filter); e != nil {
		return nil, e
	}
	q := query{family: "transfers", blocks: r.GetFilter().GetBlockRange(), match: func(m proto.Message) bool { return matchesTransfer(r.Filter, m.(*pb.TokenTransfer)) }}
	q.where, q.branches, q.args = transferSourceQuery(r.Filter)
	return s.count(ctx, r, r.Read, q, nil)
}
