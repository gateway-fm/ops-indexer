package indexerv2

import (
	"context"
	"regexp"
	"strconv"
	"testing"
	"time"

	pb "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
	"github.com/gateway-fm/chain-indexer/internal/db"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"google.golang.org/protobuf/proto"
)

// migratedPool starts PostgreSQL with the indexer schema.
func migratedPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ctx := context.Background()
	c, err := postgres.RunContainer(ctx,
		testcontainers.WithImage("postgres:15-alpine"),
		postgres.WithDatabase("testdb"), postgres.WithUsername("test"), postgres.WithPassword("test"),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).WithStartupTimeout(60*time.Second)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Terminate(context.Background()) })
	dsn, err := c.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	d, err := db.New(dsn)
	require.NoError(t, err)
	require.NoError(t, d.Migrate())
	d.Close()
	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// recordingTx records each statement's LIMIT. With drainFails, closing the
// rows reports a statement timeout, as pgx does when the server cancels the
// statement while Close drains the unread rows.
type recordingTx struct {
	pgx.Tx
	limits     []int
	drainFails bool
}

var limitRE = regexp.MustCompile(`LIMIT (\d+)\s*$`)

func (t *recordingTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if m := limitRE.FindStringSubmatch(sql); m != nil {
		n, _ := strconv.Atoi(m[1])
		t.limits = append(t.limits, n)
	}
	rows, err := t.Tx.Query(ctx, sql, args...)
	if err != nil || !t.drainFails {
		return rows, err
	}
	return &drainFailRows{Rows: rows}, nil
}

type drainFailRows struct {
	pgx.Rows
	closed bool
}

func (r *drainFailRows) Close() { r.Rows.Close(); r.closed = true }
func (r *drainFailRows) Err() error {
	if r.closed {
		return &pgconn.PgError{Code: "57014", Message: "canceling statement due to statement timeout"}
	}
	return r.Rows.Err()
}

func seedAddresses(t *testing.T, pool *pgxpool.Pool, n int) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `INSERT INTO address_stats(address,tx_count,first_seen,last_seen,is_contract)
		SELECT '0x'||lpad(to_hex(i),40,'0'),1,1,1,false FROM generate_series(1,$1) i`, n)
	require.NoError(t, err)
}

// scanOnce runs one scan in its own read-only snapshot transaction and ends it.
func scanOnce(t *testing.T, pool *pgxpool.Pool, rec *recordingTx, q query) ([]proto.Message, *pb.PageInfo, error) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	rec.Tx = tx
	s := &snapshot{ctx: ctx, tx: rec, cleanup: func() {}, cancel: func() {}, anchor: &pb.ReadAt{BlockNumber: 100}}
	return s.scan(q, false)
}

// A page that stops early leaves rows unread, and closing them drains them.
// A statement timeout during that drain is an error, not a successful page.
func TestScanReportsAnErrorRaisedWhileClosingRows(t *testing.T) {
	pool := migratedPool(t)
	seedAddresses(t, pool, 3)
	_, _, err := scanOnce(t, pool, &recordingTx{drainFails: true}, query{family: "addresses", page: &pb.PageRequest{PageSize: 1}})
	require.Error(t, err, "a drain-time statement timeout was reported as a successful page")
}
