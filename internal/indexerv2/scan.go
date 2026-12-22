package indexerv2

import (
	"fmt"
	"github.com/jackc/pgx/v5"
	"math"
	"math/big"
	"strings"

	pb "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

type query struct {
	family      string
	page        *pb.PageRequest
	blocks      *pb.BlockRange
	times       *pb.TimeRange
	consistency pb.Consistency
	match       func(proto.Message) bool
	where       string
	// branches are alternatives ORed together after where, each with the same
	// @n@ placeholders. The scan reads each one on its own index, ordered and
	// limited, and merges them: an OR read as one bitmap would collect every
	// matching row of the whole history before sorting out a page.
	branches []string
	// window, when not zero, is the first block window of a page read a
	// window at a time (windowFor sizes it from the addresses' counts).
	window uint64
	// anyBlock marks a lookup by transaction hash, a key unique across the
	// history: its block bounds are written col+0, so its cached plan reads
	// every partition's hash key (with bounds that prune, it reads their
	// block indexes instead) and drops the rows outside the range in SQL.
	// Only for the transactions family.
	anyBlock bool
	// pinned, when not nil, is the complete set of blocks the rows can be in
	// (a transaction-hash filter resolved by hashBlocks): the scan's block
	// bounds shrink to their range, which prunes every other partition, and
	// it reads unwindowed.
	pinned []int64
	args   []any
	retain bool
	// few marks a filter with few rows (query.readFew): its statement sorts
	// them all.
	few bool
	// none marks a filter no row can match (txMatchesNothing): the scan
	// answers with no rows and reads none.
	none       bool
	aggregate  bool
	searchKind pb.SearchKind
	onScanned  func(*pb.Key)
}

func keyValues(f string, k *pb.Key) ([]any, error) {
	if k == nil {
		return nil, nil
	}
	bad := func() ([]any, error) { return nil, invalid("INVALID_KEY") }
	block := func(n uint64) bool { return n <= math.MaxInt64 }
	switch f {
	case "blocks":
		x := k.GetBlock()
		if x == nil || !block(x.Number) {
			return bad()
		}
		return []any{int64(x.Number)}, nil
	case "transactions":
		x := k.GetTransaction()
		if x == nil || !block(x.BlockNumber) || len(x.Hash) != 32 {
			return bad()
		}
		return []any{int64(x.BlockNumber), int64(x.TransactionIndex), hexString(x.Hash)}, nil
	case "logs":
		x := k.GetLog()
		if x == nil || !block(x.BlockNumber) {
			return bad()
		}
		return []any{int64(x.BlockNumber), int64(x.LogIndex)}, nil
	case "transfers":
		x := k.GetTransfer()
		if x == nil || !block(x.BlockNumber) {
			return bad()
		}
		return []any{int64(x.BlockNumber), int64(x.LogIndex)}, nil
	case "internals":
		x := k.GetInternal()
		if x == nil || !block(x.BlockNumber) || len(x.TransactionHash) != 32 || len(x.TraceAddress) > maxField {
			return bad()
		}
		return []any{int64(x.BlockNumber), hexString(x.TransactionHash), x.TraceAddress}, nil
	case "tokens", "contracts":
		x := k.GetCreation()
		if x == nil || !block(x.BlockNumber) || len(x.Address) != 20 {
			return bad()
		}
		return []any{int64(x.BlockNumber), hexString(x.Address)}, nil
	case "addresses":
		x := k.GetAddress()
		if x == nil || len(x.Address) != 20 {
			return bad()
		}
		return []any{hexString(x.Address)}, nil
	case "balances":
		x := k.GetBalance()
		if x == nil || len(x.Address) != 20 || len(x.TokenAddress) != 20 {
			return bad()
		}
		return []any{hexString(x.TokenAddress), hexString(x.Address)}, nil
	case "holders":
		x := k.GetHolder()
		if x == nil || len(x.Address) != 20 || len(x.Balance) == 0 || len(x.Balance) > 78 {
			return bad()
		}
		n, ok := new(big.Int).SetString(x.Balance, 10)
		if !ok || n.Sign() < 0 || n.BitLen() > 256 || n.String() != x.Balance {
			return bad()
		}
		return []any{x.Balance, hexString(x.Address)}, nil
	case "deposits":
		x := k.GetDeposit()
		if x == nil || !block(x.L1BlockNumber) || len(x.L2TransactionHash) != 32 {
			return bad()
		}
		return []any{int64(x.L1BlockNumber), hexString(x.L2TransactionHash)}, nil
	case "inventory":
		x := k.GetInventory()
		if x == nil || len(x.TokenAddress) != 20 || !canonicalUint256(x.TokenId) {
			return bad()
		}
		return []any{hexString(x.TokenAddress), x.TokenId}, nil
	}
	return bad()
}

func (s *snapshot) scan(q query, count bool) ([]proto.Message, *pb.PageInfo, error) {
	if s.effectiveRange != nil {
		q.blocks = s.effectiveRange
	}
	from, to, end, e := s.scope(q.blocks, q.times, q.aggregate)
	if e != nil {
		return nil, nil, e
	}
	position := func(k *pb.Key) ([]any, error) {
		if q.searchKind != 0 {
			return searchKeyValues(q.searchKind, k)
		}
		return keyValues(q.family, k)
	}
	if _, e = position(q.page.GetStartAfter()); e != nil {
		return nil, nil, e
	}
	p := s.page(q.consistency)
	p.EndedAt = end
	if s.emptyScope {
		p.EndedAt = pb.EndedAt_ENDED_AT_END_OF_RANGE
		return nil, p, nil
	}
	if s.noMatch || q.none {
		return nil, p, nil
	}
	if q.pinned != nil {
		if len(q.pinned) == 0 {
			return nil, p, nil
		}
		lo, hi := q.pinned[0], q.pinned[0]
		for _, n := range q.pinned {
			lo, hi = min(lo, n), max(hi, n)
		}
		if lo >= 0 {
			from, to = max(from, uint64(lo)), min(to, uint64(hi))
		}
	}
	if from > to {
		return nil, p, nil
	}
	d := define(q.family)
	if q.searchKind != 0 {
		d.order = searchOrder(q.family)
	}
	where := []string{}
	args := []any{}
	add := func(v any) string { args = append(args, v); return fmt.Sprintf("$%d", len(args)) }
	historical := q.family != "addresses" && q.family != "balances" && q.family != "holders" && q.family != "deposits" && q.family != "inventory"
	asc := q.page.GetOrder() == pb.Order_ORDER_ASCENDING
	if historical && q.anyBlock {
		// A hash lookup reads every partition's hash key; its bounds, written
		// col+0, drop the rows outside the range before they are decoded.
		where = append(where, "r.block_number+0>="+add(int64(from)), "r.block_number+0<="+add(int64(to)))
	} else if historical {
		col := "r.block_number"
		if q.family == "blocks" {
			col = "r.number"
		}
		// Only a bound that compares the partition key directly prunes the
		// partitions beyond it: past col+0 every partition is read, each of
		// its rows filtered out one by one. One bound is still written col+0
		// where no row lies beyond it, at or below the lowest stored block
		// or at or above the head: two parameter bounds are paired into a
		// range, which a cached plan estimates at 0.5% of the table, and that
		// plan then sorts every row of a busy address. Where both bounds cut
		// rows off, both prune; the statement is distinct text, with its own
		// cached plan. (Planned for its values on every call instead, such a
		// statement often chose an ordered index scan that its LIMIT then
		// read far past.)
		//
		// Only the partitioned history families qualify: contracts and tokens
		// are one table each, never pruned, with rows below the lowest block.
		// The lowest block is the blocks table's; retention detaches blocks
		// first, so a fact partition whose detach failed stays below it until
		// the next pass, and its rows are then filtered one by one: at most
		// one partition's.
		partitioned := q.family == "blocks" || q.family == "transactions" || q.family == "logs" || q.family == "transfers" || q.family == "internals"
		lowFree, highFree := partitioned && from <= s.lowest, partitioned && to >= s.head
		low, high := col+">=", col+"<="
		switch {
		case lowFree && (asc || !highFree):
			low = col + "+0>="
		case highFree:
			high = col + "+0<="
		}
		where = append(where, low+add(int64(from)), high+add(int64(to)))
	}
	if q.family == "holders" {
		where = append(where, "r.balance>0")
	}
	if count {
		// A count reads every matching row up to its budget, in one statement
		// that joins the blocks inside the scan, where the planner can join
		// thousands of rows any way it likes, and with its branches folded into
		// one OR. The ordered branches and the join after the page serve the
		// few rows of a page, and of a count pinned to a few blocks.
		q.foldBranches()
	}
	branches := append([]string(nil), q.branches...)
	if q.where != "" || len(branches) > 0 {
		for i, v := range q.args {
			placeholder, p := fmt.Sprintf("@%d@", i+1), add(v)
			q.where = strings.ReplaceAll(q.where, placeholder, p)
			for j := range branches {
				branches[j] = strings.ReplaceAll(branches[j], placeholder, p)
			}
		}
		if q.where != "" {
			where = append(where, q.where)
		}
	}
	kv, e := position(q.page.GetStartAfter())
	if e != nil {
		return nil, nil, e
	}
	ordering := make([]string, len(d.order))
	for i, o := range d.order {
		ordering[i] = o + " DESC"
		if asc {
			ordering[i] = o + " ASC"
		}
	}
	// A windowed scan reads an address set's rows, which no index returns in
	// block order, a block window at a time, newest first (oldest first when
	// ascending), widening it until the page fills or the range ends. A page of
	// a busy set then sorts the rows of its recent blocks, not of the whole
	// history.
	windowed := q.window > 0 && !count && historical && q.pinned == nil && q.searchKind == 0 && d.order[0] == "r.block_number"
	edge, width := to, q.window
	if asc {
		edge = from
	}
	if windowed && kv != nil {
		if n, ok := kv[0].(int64); ok && n >= 0 {
			edge = min(max(uint64(n), from), to)
		}
	}
	if asc {
		edge = min(to, edge+min(width-1, to-edge))
	} else {
		edge = max(from, edge-min(width-1, edge-from))
	}
	widen := func() bool {
		if asc && edge >= to || !asc && edge <= from {
			return false
		}
		width *= 2
		if asc {
			edge += min(width, to-edge)
		} else {
			edge -= min(width, edge-from)
		}
		return true
	}
	// statement reads at most limit rows after the key values kv.
	statement := func(kv []any, limit int) (string, []any) {
		w := append([]string(nil), where...)
		a := append([]any(nil), args...)
		if windowed {
			a = append(a, int64(edge))
			if asc {
				w = append(w, fmt.Sprintf("r.block_number<=$%d", len(a)))
			} else {
				w = append(w, fmt.Sprintf("r.block_number>=$%d", len(a)))
			}
		}
		if kv != nil {
			ps := make([]string, len(kv))
			for i, v := range kv {
				a = append(a, v)
				ps[i] = fmt.Sprintf("$%d", len(a))
			}
			op := "<"
			if asc {
				op = ">"
			}
			w = append(w, "("+strings.Join(d.order, ",")+")"+op+"("+strings.Join(ps, ",")+")")
		}
		if len(w) == 0 {
			w = []string{"TRUE"}
		}
		order := " ORDER BY " + strings.Join(ordering, ",") + fmt.Sprintf(" LIMIT %d", limit)
		pick := order
		if q.few {
			// Written +0, the first key matches no index, so the rows are read
			// through the filter's own indexes and sorted.
			few := append([]string{strings.Replace(ordering[0], d.order[0], d.order[0]+"+0", 1)}, ordering[1:]...)
			pick = " ORDER BY " + strings.Join(few, ",") + fmt.Sprintf(" LIMIT %d", limit)
		}
		if count && d.join != "" && q.pinned == nil {
			return "SELECT " + d.columns + " FROM " + d.table + " " + d.join + " WHERE " + strings.Join(w, " AND ") + order, a
		}
		if d.join == "" && len(branches) == 0 {
			return "SELECT " + d.columns + " FROM " + d.table + " WHERE " + strings.Join(w, " AND ") + order, a
		}
		// The page is chosen from the fact table alone and only its rows are
		// joined to their blocks; each branch is an ordered, limited read of
		// its own index, and the union keeps a row two branches both match once.
		source := "SELECT r.* FROM " + d.table + " WHERE " + strings.Join(w, " AND ") + pick
		if len(branches) > 0 {
			parts := make([]string, len(branches))
			for i, b := range branches {
				parts[i] = "(SELECT r.* FROM " + d.table + " WHERE " + strings.Join(append(append([]string(nil), w...), b), " AND ") + order + ")"
			}
			source = strings.Join(parts, " UNION ")
		}
		return "SELECT " + d.columns + " FROM (" + source + ") r " + d.join + order, a
	}
	size := q.page.GetPageSize()
	if size == 0 {
		size = 25
	}
	if size > 100 {
		size = 100
	}
	if count {
		size = maxRows + 1
	}
	// A page reads what it needs. When SQL decides every predicate, page_size+1
	// rows settle the page. A count reads up to its budget in one statement. A
	// Go matcher can reject rows, so its page reads keyset batches that start
	// small and double: rows read but not used never exceed one batch, and
	// closing a statement drains at most that.
	limit, grow := max(int(size)+1, scanFirstBatch), true
	switch {
	case count:
		limit, grow = maxRows+1, false
	case q.match == nil:
		limit, grow = int(size)+1, false
	}
	found := []proto.Message{}
	scanned := 0
	var last *pb.Key
	// consume reads one statement's rows until the page or the budget stops it.
	consume := func(rows pgx.Rows) (read int, stop bool, err error) {
		for rows.Next() {
			if e := s.ctx.Err(); e != nil {
				return read, true, mapError(s.ctx, e)
			}
			if scanned >= maxRows || s.scanned >= maxRows {
				if count {
					if q.retain {
						return read, true, budget()
					}
					return read, true, failureCount()
				}
				p.NextStartAfter = last
				p.EndedAt = pb.EndedAt_ENDED_AT_UNSPECIFIED
				return read, true, nil
			}
			if !count && len(found) >= int(size) {
				p.NextStartAfter = last
				p.EndedAt = pb.EndedAt_ENDED_AT_UNSPECIFIED
				return read, true, nil
			}
			m, key, e := rowFact(rows, q.family)
			if e != nil {
				return read, true, e
			}
			read++
			scanned++
			s.scanned++
			if q.searchKind != 0 {
				key = &pb.Key{Value: &pb.Key_Search{Search: searchResult(q.searchKind, m).Key}}
			}
			last = key
			if q.onScanned != nil {
				q.onScanned(key)
			}
			if q.match != nil && !q.match(m) {
				continue
			}
			if !count || q.retain {
				if e = s.charge(m); e != nil {
					return read, true, e
				}
				found = append(found, m)
			} else {
				found = append(found, nil)
			}
		}
		return read, false, nil
	}
	for {
		sql, a := statement(kv, limit)
		rows, e := s.tx.Query(s.ctx, sql, a...)
		if e != nil {
			if count && !q.retain {
				return nil, nil, countError(s.ctx, e)
			}
			return nil, nil, mapError(s.ctx, e)
		}
		read, stop, ferr := consume(rows)
		// Close before Err: closing drains unread rows, and a statement timeout
		// during that drain surfaces only afterwards.
		rows.Close()
		if ferr != nil {
			return nil, nil, ferr
		}
		if e = rows.Err(); e != nil {
			if count && !q.retain {
				return nil, nil, countError(s.ctx, e)
			}
			return nil, nil, mapError(s.ctx, e)
		}
		if stop {
			break
		}
		if read < limit {
			// The window is exhausted: widen it toward the end of the range,
			// or stop when it already reaches it.
			if !windowed || !widen() {
				break
			}
		} else if grow {
			limit = min(limit*2, scanMaxBatch)
		}
		if last != nil {
			if kv, e = position(last); e != nil {
				return nil, nil, e
			}
		}
	}
	return found, p, nil
}

// scanFirstBatch and scanMaxBatch bound the keyset batches of a page whose
// predicates are partly checked in Go.
const (
	scanFirstBatch = 64
	scanMaxBatch   = 4096
)

func failureCount() error { return failure(codes.ResourceExhausted, "COUNT_BUDGET_EXCEEDED") }

// foldBranches puts the branches back into one OR condition. A small address
// set's rows are few: one bitmap read of them all costs less than ordered
// branches, whose cached plan, estimated for an average set, can walk the
// feed index past every row looking for a sparse set's.
// readFew reads a filter whose rows windowFor counted at most windowMinRows
// (small) in one statement that sorts them all: its branches fold into one
// OR, and no index is read in block order. Such a read, planned with the
// filter's estimated rows spread evenly, otherwise scans the block index
// from the end of the range and filters it, past most of the range for a
// set whose rows are few.
func (q *query) readFew() {
	q.foldBranches()
	q.few = true
}

func (q *query) foldBranches() {
	if len(q.branches) == 0 {
		return
	}
	or := "(" + strings.Join(q.branches, " OR ") + ")"
	if q.where == "" {
		q.where = or
	} else {
		q.where += " AND " + or
	}
	q.branches = nil
}
