package db

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrHistoryWipeInProgress = errors.New("indexed dataset is being replaced")

// BeginHistorySnapshot holds the shared history DDL gate BEFORE beginning RR.
// Taking a transaction advisory lock from a SELECT inside RR would pin its
// snapshot before a blocked lock is acquired, and PostgreSQL TRUNCATE is not
// MVCC-safe. A session lock on the acquired connection avoids that old snapshot.
// Call cleanup after committing or on every error; it rolls back before unlock.
func (d *DB) BeginHistorySnapshot(ctx context.Context) (pgx.Tx, func(), error) {
	return d.BeginHistorySnapshotWithLimits(ctx, 5*time.Second, 5*time.Second)
}

// BeginHistorySnapshotWithLimits applies smaller per-operation server limits.
// The original caller context remains the enclosing budget: none is extended.
//
// Setup is one round trip: a pipeline of two implicit-transaction segments.
// The first takes the gate under a transaction-local lock_timeout; its Sync
// commits that implicit transaction, so the session's own lock_timeout is
// never changed. The second begins the read-only RR transaction, sets its local
// limits and reads the wipe marker, the dataset source and the history floor.
// Its first query takes the snapshot, after the gate is held. Commit or
// rollback and the gate release then share one more round trip.
func (d *DB) BeginHistorySnapshotWithLimits(ctx context.Context, lockTimeout, statementTimeout time.Duration) (pgx.Tx, func(), error) {
	if lockTimeout < time.Millisecond || lockTimeout > 5*time.Second || statementTimeout < time.Millisecond || statementTimeout > 5*time.Second {
		return nil, nil, errors.New("history snapshot limits must be between1ms and5s")
	}
	waitCtx, cancel := context.WithTimeout(ctx, lockTimeout)
	defer cancel()
	conn, err := d.pool.Acquire(waitCtx)
	if err != nil {
		return nil, nil, err
	}
	tx := &historyTx{conn: conn}
	cleanup := func() {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if !tx.closed {
			_ = tx.Rollback(cleanCtx)
		}
		if tx.gated && !conn.Conn().IsClosed() {
			raw := conn.Hijack()
			closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer closeCancel()
			_ = raw.Close(closeCtx)
			return
		}
		conn.Release()
	}
	// A configured nonzero operator cap can tighten these bounds, never loosen.
	capped := func(name string, limit time.Duration) string {
		ms := limit.Milliseconds()
		// current_setting reports the session value with a unit ("1700ms", "1s",
		// "5min", "0"); as an interval it reads without scanning pg_settings.
		return fmt.Sprintf(`(SELECT CASE WHEN v > 0 AND v < %d THEN v ELSE %d END FROM (SELECT (extract(epoch FROM current_setting('%s')::interval) * 1000)::bigint AS v) s)::text || 'ms'`, ms, ms, name)
	}
	pl := conn.Conn().PgConn().StartPipeline(waitCtx)
	// A client-side cancellation may close its socket before the server stops
	// waiting; the local lock_timeout bounds that server-side waiter as well.
	pl.SendQueryParams(`SELECT set_config('lock_timeout', `+capped("lock_timeout", lockTimeout)+`, true)`, nil, nil, nil, nil)
	pl.SendQueryParams(`SELECT pg_advisory_lock_shared($1, 1)`, [][]byte{[]byte(strconv.Itoa(historyDDLGate))}, nil, nil, nil)
	pl.SendPipelineSync()
	pl.SendQueryParams(`BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY`, nil, nil, nil, nil)
	pl.SendQueryParams(`SELECT set_config('statement_timeout', `+capped("statement_timeout", statementTimeout)+`, true), set_config('lock_timeout', `+capped("lock_timeout", lockTimeout)+`, true)`, nil, nil, nil, nil)
	pl.SendQueryParams(`SELECT to_regclass('public.wipe_in_progress') IS NOT NULL,
		(SELECT dataset_epoch::text || ':' || COALESCE(chain_id, '') || ':' || COALESCE(encode(genesis_hash, 'hex'), '') FROM indexer_dataset_metadata WHERE id = 1),
		history_from()`, nil, nil, nil, nil)
	pl.SendPipelineSync()
	// Each segment can only fail at its last statement (the gate wait, the
	// snapshot read), so no statement is skipped. A failed gate still lets the
	// second segment run after its Sync: every result is read, then a begun
	// transaction is rolled back.
	var wiping bool
	var setupErr error
	err = pl.Flush()
	for step := 0; err == nil && step < 7; step++ {
		res, e := pl.GetResults()
		if e == nil {
			if rr, ok := res.(*pgconn.ResultReader); ok {
				if step == 5 && rr.NextRow() {
					v := rr.Values()
					wiping = string(v[0]) == "t"
					if v[1] != nil {
						tx.source, tx.sourceRead = string(v[1]), true
					}
					if floor, pe := strconv.ParseUint(string(v[2]), 10, 64); pe == nil {
						tx.floor, tx.floorRead = floor, true
					}
				}
				_, e = rr.Close()
			}
		}
		switch {
		case e != nil && conn.Conn().IsClosed():
			err = e
		case e != nil:
			if setupErr == nil {
				setupErr = e
			}
		case step == 1:
			tx.gated = true
		case step == 3:
			tx.begun = true
		}
	}
	if closeErr := pl.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = setupErr
	}
	if err == nil && (!tx.gated || !tx.begun) {
		err = errors.New("history snapshot setup did not complete")
	}
	if err != nil {
		if tx.gated {
			err = fmt.Errorf("history snapshot setup: %w", err)
		} else {
			err = fmt.Errorf("acquire history snapshot gate: %w", err)
		}
		if !conn.Conn().IsClosed() {
			if tx.begun {
				_ = tx.Rollback(context.WithoutCancel(ctx))
			} else if tx.gated {
				tx.release(context.WithoutCancel(ctx))
			}
		}
		tx.closed = true
		cleanup()
		return nil, nil, err
	}
	if wiping {
		cleanup()
		return nil, nil, ErrHistoryWipeInProgress
	}
	return tx, cleanup, nil
}

// historyTx is the RR transaction of a history snapshot. BeginHistorySnapshot
// began it inside its setup pipeline, so pgx did not, and Commit and Rollback
// release the gate in the same round trip.
type historyTx struct {
	conn                  *pgxpool.Conn
	gated, begun, closed  bool
	source                string
	floor                 uint64
	sourceRead, floorRead bool
}

// historySnapshotState returns the dataset source and history floor that a
// history snapshot read in its setup, when tx is one.
func historySnapshotState(tx pgx.Tx) (source string, sourceOK bool, floor uint64, floorOK bool) {
	if h, ok := tx.(*historyTx); ok {
		return h.source, h.sourceRead, h.floor, h.floorRead
	}
	return "", false, 0, false
}

func (t *historyTx) finish(ctx context.Context, verb string) error {
	if t.closed {
		return pgx.ErrTxClosed
	}
	t.closed = true
	sql := verb
	if t.gated {
		sql += fmt.Sprintf(`; SELECT pg_advisory_unlock_shared(%d, 1)`, historyDDLGate)
	}
	results, err := t.conn.Conn().PgConn().Exec(ctx, sql).ReadAll()
	if err == nil {
		for _, r := range results {
			if r.Err != nil {
				err = r.Err
			}
		}
	}
	if err == nil {
		t.gated = false
	}
	return err
}

// release frees the gate after a setup that held it but never began the transaction.
func (t *historyTx) release(ctx context.Context) {
	if _, err := t.conn.Exec(ctx, `SELECT pg_advisory_unlock_shared($1, 1)`, historyDDLGate); err == nil {
		t.gated = false
	}
}

func (t *historyTx) Commit(ctx context.Context) error   { return t.finish(ctx, "COMMIT") }
func (t *historyTx) Rollback(ctx context.Context) error { return t.finish(ctx, "ROLLBACK") }
func (t *historyTx) Begin(context.Context) (pgx.Tx, error) {
	return nil, errors.New("history snapshot: nested transactions are not supported")
}
func (t *historyTx) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, src pgx.CopyFromSource) (int64, error) {
	return 0, errors.New("history snapshot: read only")
}
func (t *historyTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	return t.conn.SendBatch(ctx, b)
}
func (t *historyTx) LargeObjects() pgx.LargeObjects { return pgx.LargeObjects{} }
func (t *historyTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	return t.conn.Conn().Prepare(ctx, name, sql)
}
func (t *historyTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if t.closed {
		return pgconn.CommandTag{}, pgx.ErrTxClosed
	}
	return t.conn.Exec(ctx, sql, args...)
}
func (t *historyTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if t.closed {
		return nil, pgx.ErrTxClosed
	}
	return t.conn.Query(ctx, sql, args...)
}
func (t *historyTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return t.conn.QueryRow(ctx, sql, args...)
}
func (t *historyTx) Conn() *pgx.Conn { return t.conn.Conn() }

// queryThenCommit runs a transaction's last query and its commit. For a history
// snapshot the query, the COMMIT and the gate release go out as one batch;
// finish reads the commit and must be called after the rows are closed.
func queryThenCommit(ctx context.Context, tx pgx.Tx, sql string, args []any) (pgx.Rows, func() error, error) {
	h, ok := tx.(*historyTx)
	if !ok || h.closed || !h.gated {
		rows, err := tx.Query(ctx, sql, args...)
		if err != nil {
			return nil, nil, err
		}
		return rows, func() error { return tx.Commit(ctx) }, nil
	}
	b := &pgx.Batch{}
	b.Queue(sql, args...)
	b.Queue("COMMIT")
	b.Queue("SELECT pg_advisory_unlock_shared($1, 1)", historyDDLGate)
	br := h.conn.SendBatch(ctx, b)
	finish := func() error {
		_, commitErr := br.Exec()
		_, unlockErr := br.Exec()
		closeErr := br.Close()
		if commitErr == nil {
			// The transaction ended; a failed release leaves gated set and
			// cleanup closes the connection.
			h.closed = true
			if unlockErr == nil && closeErr == nil {
				h.gated = false
			}
		}
		if commitErr != nil {
			return commitErr
		}
		if unlockErr != nil {
			return unlockErr
		}
		return closeErr
	}
	rows, err := br.Query()
	if err != nil {
		_ = finish()
		return nil, nil, err
	}
	return rows, finish, nil
}
