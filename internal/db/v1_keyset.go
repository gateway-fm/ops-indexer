package db

// V1 keeps its original wire types and ordering. These queries provide the
// bounded keyset adapter behind both its opaque and legacy numbered pages.
import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

var ErrV1PageBudget = errors.New("page size or offset out of range")

// ErrV1ListTooLarge refuses a complete read over its row or size cap.
var ErrV1ListTooLarge = errors.New("list exceeds the complete-read cap")
var ErrV1BlockNotFound = errors.New("block hash not found")
var ErrV1Cursor = errors.New("cursor does not belong to this source or has an invalid key")

type V1HistoryPruned struct{ Floor uint64 }

func (e *V1HistoryPruned) Error() string {
	return fmt.Sprintf("history before block %d is pruned", e.Floor)
}

// V1PagePosition is private server continuation state, never a wire schema.
type V1PagePosition struct {
	Key      []string `json:"k,omitempty"`
	Source   string   `json:"s"`
	Block    uint64   `json:"b,omitempty"`
	Terminal bool     `json:"p,omitempty"`
	Page     int      `json:"n,omitempty"`
}
type V1PageInput struct {
	Position    V1PagePosition
	Limit, Page int
	Skip        int
	// Complete > 0 reads the whole filtered list instead of a page: at most
	// Complete rows from the first row, in one snapshot, with Total set to the
	// row count and no continuation. More rows than Complete is
	// ErrV1ListTooLarge, never a truncated list. Limit, Page and Skip are
	// ignored; a continuation Position is refused.
	Complete int
	// CompleteBytes > 0 also refuses, before the rows are loaded, a complete
	// list whose rows' text form exceeds twice this many bytes. It bounds
	// memory only; the caller checks the exact response size.
	CompleteBytes int
}
type V1PageResult[T any] struct {
	Rows  []T
	Total int64
	Next  *V1PagePosition
	Page  int
}
type v1Order struct {
	column, cast string
	descending   bool
}
type v1Query[T any] struct {
	columns, from, history string
	blockHash              string
	conditions             []string
	args                   []any
	order                  []v1Order
	lower, upper           uint64
	total                  string
	skipTotal              bool
	totalArgs              []any
	scan                   func(pgx.Rows) ([]T, error)
	// txHash, when set, scopes the list to one transaction's rows, which all
	// share its block. While the transaction is retained, its list is whole
	// even when empty; only a pruned or unknown one may have lost rows.
	txHash string
	// fetch, when set, reads one page after key instead of the generic
	// SELECT ... WHERE ... ORDER BY ... LIMIT, for a source whose plain form
	// cannot use an index. lower is the effective lower block (history floor
	// or the range start); upper is the exclusive range end, 0 for none. It
	// must return the same rows in the same order as the generic form.
	fetch func(lower, upper uint64, key []string, limit int) (string, []any, error)
	key   func(T) []string
	block func(T) uint64
}

func (q *v1Query[T]) add(condition string, value any) {
	q.args = append(q.args, value)
	q.conditions = append(q.conditions, fmt.Sprintf(condition, len(q.args)))
}
func (q *v1Query[T]) blockRange(lower, upper uint64) {
	q.lower, q.upper = lower, upper
	if lower > 0 {
		q.add(q.history+">=$%d", lower)
	}
	if upper > 0 {
		q.add(q.history+"<$%d", upper)
	}
}
func (q *v1Query[T]) where() string {
	if len(q.conditions) == 0 {
		return "TRUE"
	}
	return strings.Join(q.conditions, " AND ")
}
func (q *v1Query[T]) orderSQL() string {
	parts := make([]string, len(q.order))
	for i, o := range q.order {
		parts[i] = o.column
		if o.descending {
			parts[i] += " DESC"
		} else {
			parts[i] += " ASC"
		}
	}
	return strings.Join(parts, ",")
}
func (q *v1Query[T]) seek(key []string) (string, []any, error) {
	args := append([]any(nil), q.args...)
	if len(key) == 0 {
		return "", args, nil
	}
	if len(key) != len(q.order) {
		return "", nil, ErrV1Cursor
	}
	// When every key column sorts the same way, one row-value comparison is an
	// index condition: the scan starts at the cursor. The expanded OR below is a
	// filter, so the scan walked every row between the first page and the cursor.
	if sameDirection(q.order) {
		cols := make([]string, len(key))
		refs := make([]string, len(key))
		for i, o := range q.order {
			args = append(args, key[i])
			cols[i] = o.column
			refs[i] = fmt.Sprintf("$%d::%s", len(args), o.cast)
		}
		op := ">"
		if q.order[0].descending {
			op = "<"
		}
		return " AND (" + strings.Join(cols, ",") + ")" + op + "(" + strings.Join(refs, ",") + ")", args, nil
	}
	parts := make([]string, len(key))
	prefix := []string{}
	for i, o := range q.order {
		args = append(args, key[i])
		ref := fmt.Sprintf("$%d::%s", len(args), o.cast)
		op := ">"
		if o.descending {
			op = "<"
		}
		parts[i] = "(" + strings.Join(append(append([]string(nil), prefix...), o.column+op+ref), " AND ") + ")"
		prefix = append(prefix, o.column+"="+ref)
	}
	return " AND (" + strings.Join(parts, " OR ") + ")", args, nil
}

// page reads up to limit rows after key.
func (q *v1Query[T]) page(ctx context.Context, tx pgx.Tx, where string, lower uint64, key []string, limit int) (pgx.Rows, error) {
	sql, args, err := q.pageSQL(where, lower, key, limit)
	if err != nil {
		return nil, err
	}
	return tx.Query(ctx, sql, args...)
}

// pageSQL is the statement that reads up to limit rows after key.
func (q *v1Query[T]) pageSQL(where string, lower uint64, key []string, limit int) (string, []any, error) {
	return q.pageSQLAt(where, lower, key, limit, 0)
}

// pageSQLAt is pageSQL after skipping offset rows on the server, as numbered
// pages always did. A source with its own fetch cannot skip on the server.
func (q *v1Query[T]) pageSQLAt(where string, lower uint64, key []string, limit, offset int) (string, []any, error) {
	if q.fetch != nil {
		if offset > 0 {
			return "", nil, fmt.Errorf("v1 page: offset on a fetch source")
		}
		return q.fetch(lower, q.upper, key, limit)
	}
	seek, args, err := q.seek(key)
	if err != nil {
		return "", nil, err
	}
	args = append(args, limit)
	sql := "SELECT " + q.columns + " FROM " + q.from + " WHERE " + where + seek + " ORDER BY " + q.orderSQL() + fmt.Sprintf(" LIMIT $%d", len(args))
	if offset > 0 {
		args = append(args, offset)
		sql += fmt.Sprintf(" OFFSET $%d", len(args))
	}
	return sql, args, nil
}

func sameDirection(order []v1Order) bool {
	if len(order) == 0 {
		return false
	}
	for _, o := range order[1:] {
		if o.descending != order[0].descending {
			return false
		}
	}
	return true
}

// v1SkipStep is how many rows one statement reads while a numbered page on a
// fetch source walks to its start.
const v1SkipStep = 1000

func v1Read[T any](ctx context.Context, d *DB, q v1Query[T], in V1PageInput) (out V1PageResult[T], err error) {
	if in.Complete > 0 {
		// A complete read starts at the first row and never continues.
		if in.Position.Source != "" || len(in.Position.Key) > 0 || in.Position.Terminal {
			return out, ErrV1Cursor
		}
		in.Limit, in.Page, in.Skip = in.Complete, 1, 0
	} else if in.Limit < 1 || in.Limit > 1000 {
		return out, ErrV1PageBudget
	}
	if in.Page < 1 {
		in.Page = 1
	}
	if len(in.Position.Key) > 0 || in.Position.Terminal {
		in.Page = in.Position.Page + 1
	}
	// Numbered pages serve every page the total advertises, as the deployed
	// Explorer pages by number and never sends a cursor. Their cost is bounded
	// by the statement and call deadlines, not by refusing deep pages. Page
	// arrives as an int32 and Limit is at most 1000, so the product fits.
	if in.Skip < 0 || in.Page > math.MaxInt32 {
		return out, ErrV1PageBudget
	}
	tx, cleanup, err := d.BeginHistorySnapshot(ctx)
	if err != nil {
		return out, err
	}
	defer cleanup()
	// Database identity and genesis bind the old API to the selected data source.
	// The dataset epoch also invalidates continuations after a destructive wipe.
	// The snapshot's setup already read the source and the floor.
	source, sourceOK, setupFloor, floorOK := historySnapshotState(tx)
	if !sourceOK {
		err = tx.QueryRow(ctx, `SELECT dataset_epoch::text || ':' || COALESCE(chain_id,'') || ':' || COALESCE(encode(genesis_hash,'hex'),'') FROM indexer_dataset_metadata WHERE id=1`).Scan(&source)
		if err != nil {
			return out, err
		}
	}
	if in.Position.Source != "" && in.Position.Source != source {
		return out, ErrV1Cursor
	}
	var floor uint64
	var retainedTx bool
	if q.history != "" {
		if floorOK {
			floor = setupFloor
		} else if err = tx.QueryRow(ctx, `SELECT history_from()`).Scan(&floor); err != nil {
			return out, err
		}
		if q.blockHash != "" {
			var number uint64
			err = tx.QueryRow(ctx, `SELECT number FROM blocks WHERE hash=$1`, q.blockHash).Scan(&number)
			if errors.Is(err, pgx.ErrNoRows) {
				return out, ErrV1BlockNotFound
			}
			if err != nil {
				return out, err
			}
			if number < floor {
				return out, ErrV1BlockNotFound
			}
			q.lower = max(q.lower, number)
			if q.upper == 0 || number+1 < q.upper {
				q.upper = number + 1
			}
		}
		if floor > 0 && ((q.upper > 0 && q.upper <= floor) || (in.Position.Block > 0 && in.Position.Block < floor) || in.Position.Terminal) {
			return out, &V1HistoryPruned{Floor: floor}
		}
		if q.txHash != "" && floor > 0 {
			if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM transactions WHERE hash=$1 AND block_number>=$2)`, q.txHash, floor).Scan(&retainedTx); err != nil {
				return out, err
			}
		}
		q.add(q.history+">=$%d", floor)
	}
	// prunable: rows of this list may lie below the floor, so an empty or
	// final page cannot claim the list ended.
	prunable := q.history != "" && floor > q.lower && !retainedTx
	if in.Position.Terminal {
		return out, ErrV1Cursor
	}
	where := q.where()
	countSQL := "SELECT COUNT(*) FROM " + q.from + " WHERE " + where
	countArgs := q.args
	if q.total != "" {
		countSQL = q.total
		countArgs = q.totalArgs
	}
	// A complete read counts the rows it returns instead.
	if !q.skipTotal && in.Complete == 0 {
		if err = tx.QueryRow(ctx, countSQL, countArgs...).Scan(&out.Total); err != nil {
			return out, err
		}
	}
	if in.Complete > 0 && q.fetch == nil {
		// Refuse an oversized list before loading its rows: count them and
		// size their text form, which tracks the encoded response size. The
		// caller still checks the exact response size; this bounds memory.
		var n, size int64
		guard := "SELECT count(*),COALESCE(sum(octet_length(r::text)),0) FROM (SELECT " + q.columns + " FROM " + q.from + " WHERE " + where + fmt.Sprintf(" LIMIT $%d) r", len(q.args)+1)
		if err = tx.QueryRow(ctx, guard, append(append([]any(nil), q.args...), in.Complete+1)...).Scan(&n, &size); err != nil {
			return out, err
		}
		if n > int64(in.Complete) || in.CompleteBytes > 0 && size > 2*int64(in.CompleteBytes) {
			return V1PageResult[T]{}, ErrV1ListTooLarge
		}
	}
	key := in.Position.Key
	skip := in.Skip
	if skip == 0 && in.Position.Source == "" {
		skip = (in.Page - 1) * in.Limit
	}
	// A numbered page skips its preceding rows on the server, in the final read.
	// A fetch source has no OFFSET: it walks complete keysets to the page start.
	offset := 0
	if in.Position.Source == "" && q.fetch == nil {
		offset, skip = skip, 0
	}
	for skipped := 0; skipped < skip && in.Position.Source == ""; {
		step := min(v1SkipStep, skip-skipped)
		rows, e := q.page(ctx, tx, where, max(floor, q.lower), key, step)
		if e != nil {
			return out, e
		}
		items, e := q.scan(rows)
		rows.Close()
		if e != nil {
			return out, e
		}
		if len(items) < step {
			if prunable {
				return out, &V1HistoryPruned{Floor: floor}
			}
			out.Page = in.Page
			return out, tx.Commit(ctx)
		}
		key = q.key(items[len(items)-1])
		skipped += len(items)
	}
	// The last read goes out with the commit (and, for a history snapshot,
	// the gate release) in one round trip.
	sql, args, err := q.pageSQLAt(where, max(floor, q.lower), key, in.Limit+1, offset)
	if err != nil {
		return out, err
	}
	rows, finish, err := queryThenCommit(ctx, tx, sql, args)
	if err != nil {
		return out, err
	}
	out.Rows, err = q.scan(rows)
	rows.Close()
	if commitErr := finish(); err == nil {
		err = commitErr
	}
	if err != nil {
		return out, err
	}
	out.Page = in.Page
	more := len(out.Rows) > in.Limit
	if more && in.Complete > 0 {
		return V1PageResult[T]{}, ErrV1ListTooLarge
	}
	if more {
		out.Rows = out.Rows[:in.Limit]
	}
	if len(out.Rows) == 0 && prunable {
		return out, &V1HistoryPruned{Floor: floor}
	}
	if in.Complete > 0 {
		// Every row is here. The complete lists are one block's or one
		// transaction's rows, or current state, so none straddles the floor.
		out.Total = int64(len(out.Rows))
		return out, nil
	}
	if len(out.Rows) > 0 && (more || prunable) {
		last := out.Rows[len(out.Rows)-1]
		next := &V1PagePosition{Key: q.key(last), Source: source, Page: in.Page, Terminal: !more}
		if q.block != nil {
			next.Block = q.block(last)
		}
		out.Next = next
	}
	return out, nil
}
func v1U(v uint64) string                { return strconv.FormatUint(v, 10) }
func v1I(v int) string                   { return strconv.Itoa(v) }
func v1I64(v int64) string               { return strconv.FormatInt(v, 10) }
func v1Desc(column, cast string) v1Order { return v1Order{column, cast, true} }
func v1Asc(column, cast string) v1Order  { return v1Order{column, cast, false} }

// V1PageSource binds an optional archive-node block continuation to the same
// selected dataset as database-backed pages. Node data is never persisted here.
func (d *DB) V1PageSource(ctx context.Context) (string, error) {
	tx, cleanup, err := d.BeginHistorySnapshot(ctx)
	if err != nil {
		return "", err
	}
	defer cleanup()
	var source string
	err = tx.QueryRow(ctx, `SELECT dataset_epoch::text || ':' || COALESCE(chain_id,'') || ':' || COALESCE(encode(genesis_hash,'hex'),'') FROM indexer_dataset_metadata WHERE id=1`).Scan(&source)
	if err != nil {
		return "", err
	}
	return source, tx.Commit(ctx)
}
