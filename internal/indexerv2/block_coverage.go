package indexerv2

import (
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
)

// A revision covers row edits. Layout includes physical relation IDs as well
// as membership so a partition detach, attach, or TRUNCATE invalidates proof
// even if no block row trigger fired. The attachment tuple also distinguishes
// detach and reattach of the same table with unchanged physical storage.
type blockCoverageKey struct {
	epoch, revision, layout string
}

type blockCoverage struct {
	key      blockCoverageKey
	from, to uint64
}

// blockCoverageRead is the coverage state begin read with the snapshot.
type blockCoverageRead struct {
	read    bool
	key     blockCoverageKey
	highest *int64
	stable  bool
}

func blockCoverageState(r *snapshot) (key blockCoverageKey, highest *int64, stable bool, err error) {
	if r.coverage.read {
		return r.coverage.key, r.coverage.highest, r.coverage.stable, nil
	}
	key.epoch = r.epoch
	err = r.tx.QueryRow(r.ctx, `
 WITH RECURSIVE relations(oid, detaching, attached) AS (
    SELECT 'blocks'::regclass::oid, false, '-'::text
    UNION ALL
    SELECT i.inhrelid, i.inhdetachpending, i.xmin::text FROM pg_inherits i JOIN relations r ON r.oid = i.inhparent
 ), layout AS (
    SELECT string_agg(oid::text || ':' || coalesce(pg_relation_filenode(oid)::text, '-') || ':' || attached, ',' ORDER BY oid) AS ids,
           NOT bool_or(detaching) AS stable FROM relations
 )
 SELECT c.revision::text, c.highest, layout.ids, layout.stable
 FROM indexer_block_coverage c CROSS JOIN layout WHERE c.id=1`).Scan(&key.revision, &highest, &key.layout, &stable)
	if err == pgx.ErrNoRows {
		// Without a watermark fall back to checking the full range.
		err = nil
	}
	return
}

// proveBlockCoverage reuses only a contiguous run proved inside a PostgreSQL
// snapshot. If the read sees the same revision and relation layout, additions
// can only extend that run. Any unproved suffix is counted in this snapshot.
func (s *Service) proveBlockCoverage(r *snapshot, floor, retained, number uint64, pinned bool) (uint64, error) {
	key, highest, stable, err := blockCoverageState(r)
	if err != nil {
		return 0, err
	}
	cacheable := stable && highest != nil && *highest >= int64(number)
	verifyFrom := retained
	if cacheable {
		if previous := s.blockCoverage.Load(); previous != nil && previous.key == key && previous.from <= retained && previous.to >= retained {
			if number <= previous.to {
				return floor, nil
			}
			verifyFrom = previous.to + 1
		}
	}
	var count int64
	if err := r.tx.QueryRow(r.ctx, `SELECT count(*) FROM blocks WHERE number BETWEEN $1 AND $2`, int64(verifyFrom), int64(number)).Scan(&count); err != nil {
		return 0, err
	}
	if uint64(count) != number-verifyFrom+1 {
		if pinned {
			return 0, failure(codes.Aborted, "INDEX_RUN_CHANGED")
		}
		var next int64
		if err := r.tx.QueryRow(r.ctx, `WITH ordered AS (SELECT number,lag(number) OVER (ORDER BY number) AS previous FROM blocks WHERE number BETWEEN $1 AND $2) SELECT max(number) FILTER (WHERE previous IS NULL OR number>previous+1) FROM ordered`, int64(retained), int64(number)).Scan(&next); err != nil {
			return 0, err
		}
		floor = uint64(next)
		retained = floor
	}
	if cacheable {
		s.blockCoverage.Store(&blockCoverage{key: key, from: retained, to: number})
	}
	return floor, nil
}
