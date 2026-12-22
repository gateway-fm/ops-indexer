# Indexer V2 API

`chain_indexer.v2.IndexerService` is a typed, consumer-agnostic read API. Its
protocol files are in `proto/chain_indexer/v2`; generated Go clients are in
`gen/go/chain_indexer/v2`. V1 remains a separately registered package.

The API has no viewer authentication, access rules or redaction. Privacy
installations isolate its port so only OPS can connect. Consumers authorize and
redact data. No request contains a database DSN, SQL expression, viewer token,
organization permission, policy or choice of upstream node.

## Read boundaries

Every RPC accepts `ReadContext`. The first request may omit `read_at`, epoch and
run floor. The response selects and returns an anchor, dataset epoch and run
floor. Continuations send all three unchanged, plus their typed `start_after`.
A continuation without that complete context is invalid. A caller retains the
same deadline and operation budget across calls.

Each call checks the following inside one `REPEATABLE READ READ ONLY`
transaction, queries its rows in that transaction, then waits for a known
successful commit before returning usable results:

1. Read the durable dataset epoch and initialized chain identity. An epoch
   mismatch is `ABORTED / DATASET_EPOCH_CHANGED`. Uninitialized identity or an
   empty dataset is `UNAVAILABLE / INDEXER_BEHIND`.
2. Read the fresh retention watermark. A pruned anchor or resume position is
   `OUT_OF_RANGE / HISTORY_PRUNED`; this check precedes contiguity failures.
3. Validate the exact anchor block number and 32-byte hash. A hash mismatch is
   `ABORTED / CHAIN_REORGED`; an anchor above the stored head is
   `UNAVAILABLE / INDEXER_BEHIND`.
4. Prove actual block coverage of the retained run. A physical block count is
   authoritative; `missing_block_ranges` is only a hint. On an initial mismatch,
   the highest actual hole determines the floor using a bounded ordered gap
   query. Empty spans, a missing first block and a missing anchor are handled
   explicitly. A new gap in a pinned retained run is
   `ABORTED / INDEX_RUN_CHANGED`.

A dataset beginning at block 1 is incomplete at block 0; zero is not silently
assumed empty. Unbounded exact aggregates fail with `INDEXER_BEHIND` there.
A caller may explicitly request a covered range beginning at 1. Complete-history
ingest includes the actual configured node's empty genesis header when applicable.

Backfill never widens a pinned run. When retention advances, the original
`run_floor_block` stays unchanged and coverage is checked only over
`max(history_from_block, run_floor_block)..read_at`. Ordinary pruning is not an
index-run change. Lists clip ranges to those floors, never returning rows still
physically present below the watermark. Exact aggregates return
`HISTORY_PRUNED` if their requested scope intersects pruned history and
`INDEXER_BEHIND` if it extends below the index run; they never silently clip.

This proves coverage of retained indexed block facts. It does not prove that
trace ingestion captured every chain frame. Internal transactions are all
retained indexed frames; historical receipt-skipping ingest settings can also
leave indexed children absent. Coverage does not certify capture of every chain
receipt, log or trace. A consumer requiring authoritative traces verifies
those frames against its node before display.

## Paging and keys

Default page size is 25; the maximum is 100. Zero selects the default, negative
is invalid, and an excessive value clamps to the maximum. Default order is
descending. All supported orders include their unique tie-breaker.

| Family | Key | Consistency |
|---|---|---|
| Blocks | number | SNAPSHOT |
| Transactions | block, transaction index, hash | SNAPSHOT |
| Logs | block, log index | SNAPSHOT |
| Transfers | block, log index | SNAPSHOT |
| Internals | block, transaction hash, trace address in C collation | SNAPSHOT of indexed frames |
| Contracts and tokens | creation block, address | CURRENT |
| Addresses | address | CURRENT |
| Balances | token address, holder address | CURRENT |
| Holders | numeric balance, address | CURRENT |
| Counterparties | address | CURRENT, atomic exact set |
| Search | kind, block, identity | CURRENT for mixed kinds |
| OP deposits | L1 block, L2 transaction hash | CURRENT |
| NFT inventory | token address, numeric token id | CURRENT |

Search visits kinds in the search key's total order and applies the typed
position in each family's SQL seek. It returns a scan-position continuation at
the page or shared candidate budget, including zero-match pages; it does not
materialize a whole matching catalog before returning the first page. Historical
search scope reports the applicable retention or index floor when exhausted.

Every returned fact carries its own typed key. `PageInfo.next_start_after` is
the last **scanned** position, including an empty page cut by the scan budget.
A consumer stopping partway through a response resumes from the last row it
used. Only an absent continuation means terminal. A terminal response reports
`END_OF_RANGE`, `RETENTION_FLOOR` or `INDEX_FLOOR`; a nonterminal response has
`ENDED_AT_UNSPECIFIED`. Enum values have their protobuf `ENDED_AT_` prefix.

CURRENT values are not historical snapshots. In particular, mutable balances
and holder ordering can cause skips or repeats across pages. Contracts and token
metadata can be backfilled after their creation blocks were indexed. No list
response contains an approximate or unfiltered total.

## Typed filters and exact aggregates

Addresses are 20 bytes, hashes and topics are 32 bytes. Quantity strings are
lossless decimal values; optional fields preserve SQL nulls. Native ABI JSON is
one fixed contract fact, never a query language. Blocks and timestamp ranges
are inclusive. Timestamps refer to block timestamps, not row creation times.

Set fields are messages: absent means no restriction; present and empty means
match nothing, and a read with such a set answers at once: no rows and the
end of the range, a zero count, or zero history buckets.
Different filter fields combine with AND. Transaction
`destinations` is a union of destination intervals and exact creation keys,
ANDed with the remaining filters. A destination interval is half open at
`(block, transaction_index)` precision; it is never rounded to a block. A
creation requires a NULL transaction destination and matches its full
`(hash, block, index)` key. A single transaction hash
can be combined with these filters, and `transaction_hashes` restricts a
transaction list or count to a set of at most 4,096 hashes. A transaction
hash is stored in one block of a consistent dataset. Only an inconsistent one
stores a hash in more: a single `transaction_hash` then fails with
`INCONSISTENT_DATA`, and a `transaction_hashes` set returns its newest copy
in the range, and an older copy too when it falls in the same lookup window
or in a block another hash of the set resolves to. Exact block selectors and a known indexed
parent hash narrow the block scope by intersection before retention checks;
the parent lookup uses the same read snapshot. Contradictory selectors match
nothing. An unknown hash does not establish coverage or turn missing history
into an exact zero. Broad time filters do not expand an explicitly narrower
block scope. V2 never implicitly applies `HiddenTxTypes`.

`ListCounterparties` returns the complete bounded exact destination set with
per-destination block bounds and global bounds over all selected transactions,
including creations whose contract metadata has not been backfilled. It includes
ordinary destinations and
contracts of top-level creations only: the transaction's `to` is NULL and the
contract joins on both creation hash and block. Factory-created contracts and
contracts from another block do not widen this set. Over-cap sets fail; they
are not truncated or paged. Protected consumers re-read this CURRENT set with
the original selectors and compare their canonical digest before delivery.

`BatchFirstActivity` preserves target input order. Each entry contains the first
matching transaction in ascending `(block, index, hash)` order, or an absent
transaction for a target without a match. All destination and scope predicates
still apply. `CountTransactions`, `CountLogs` and `CountTokenTransfers` use the
same filters as their corresponding lists and return an exact answer or error.
For transactions, `match_any` matches the sender (`from`), recipient (`to`),
or hash (`transaction_hashes`) against the supplied sets. Each set has the
existing 4,096-entry limit. An empty `match_any` matches nothing. The block
range and all other filters apply to the whole union, and a transaction that
matches several alternatives contributes once to the count.

A log filter can restrict `ListLogs` and `CountLogs` to a set of transaction
hashes (`transaction_hashes`) and to logs whose `topic1`, `topic2` or `topic3`
is in a set (`any_indexed_topic`): an address passed as an indexed event
argument, left-padded to 32 bytes. Each set holds at most 4,096 entries, and
they combine with the other log filters by AND. Logs carry no transaction-hash
index by default, so the hashes are first resolved, in the same snapshot, to
the retained blocks holding those transactions, and the log read seeks only
those blocks. A hash without a retained transaction matches no log; a single
`transaction_hash` without a transaction at or below the anchor answers no
rows without reading any.
`topic1`–`topic3` are not indexed either: `any_indexed_topic` is accepted only
with `transaction_hashes`, `transaction_hash`, `block_number` or a
`block_range` of at most 1,000 blocks, and is otherwise `INVALID_FILTER`.

## Points and batch children

`GetBlock` and `GetTransaction` explicitly return `SOURCE_INDEXER` or
`SOURCE_NODE`. Only these point methods may use configured node lookup for
pruned data; range methods never fall back to the node. A point transaction
contains parent and receipt metadata only. It remains usable when a batch's
children exceed their cap.

`BatchGetTransactions` accepts at most 256 hashes and preserves request order,
including duplicates. It returns all retained indexed logs, transfers and
internal frames for every parent, or an explicit error for the whole call.
Missing parents fail the entire batch with `NOT_FOUND`. Child queries restrict
both selected parent hashes and their block numbers; they do not depend on an
optional global transaction-hash index. Child rows are not
silently truncated. Consumers can recover from a child cap using parent-only
`GetTransaction` and separately paged child methods.

## Statistics, history and catalogs

`GetTransactionHistory` returns transaction counts per UTC bucket: HOUR and
DAY align to multiples of their width since the epoch, WEEK to Monday 00:00
UTC (so a WEEK window starts at 345,600, 1970-01-05, or later). The request
names a time range with both ends; the filter is an ordinary
`TransactionFilter` without its own block or time range. Buckets run from the
one containing the start to the one containing the end or the anchor's
timestamp, whichever is earlier, at most 1,000 after that clipping, and empty
buckets are zero.

Unfiltered DAY and WEEK buckets come from the stored daily statistics, the
rows `GetDailyStats` returns: whole UTC days from the one containing the
start, CURRENT, available for pruned days too, and a fixed number of rows per
bucket whatever the chain's size. A WEEK bucket that begins before the start
counts no day before the start's. The newest day is still growing.

Every other history read is an exact SNAPSHOT count. Block timestamps never
decrease, so the window maps to one contiguous block range, and the
exact-aggregate rules apply to it: a window that may include pruned blocks is
`HISTORY_PRUNED`, one that may include blocks below the index run is
`INDEXER_BEHIND`, never a clipped count. On a pruning deployment a window
starts strictly after `GetChainView.pruned_through_timestamp`. When indexing
began above the retention floor, it starts strictly after the timestamp of
block `PageInfo.run_floor_block`, which `GetBlock` returns. The first and last
buckets count only the part inside the range. An unfiltered HOUR window sums
the indexed blocks' `transaction_count` and examines at most 1,500,000 blocks:
the 168 hours V1's hourly history covers, on a chain of up to 2 blocks per
second, with headroom; a longer window on such a chain needs DAY buckets.
Sender, recipient, hash and `match_any` filters count in SQL and examine at
most 250,000 matching transactions. `any_party`, `destinations` and
`transaction_types` take the row scan with its 20,000-row budget. Past its
budget, or past the statement timeout, a history count fails with
`COUNT_BUDGET_EXCEEDED`; narrow the window, or chart days without a filter.

`GetChainStats` returns the ingest-maintained totals of blocks, transactions,
addresses and tokens. They include pruned history and are CURRENT. The
average block time is taken over the newest 100 retained blocks at the
anchor. `stats_complete` is false while a stats backfill is still counting
history below the index run.

`GetDailyStats` returns the stored daily rows between two inclusive UTC dates
(`YYYY-MM-DD`, at most 3,660 days). They are CURRENT, survive pruning, and the
current day is still growing.

`GetGasPrices` takes the 25th, 50th and 75th percentile of the non-zero gas
prices among the newest `sample_size` retained transactions at the anchor
(default and maximum 10,000). The sample is taken first and zero prices are
dropped after, so a chain of mostly free transactions still reads at most
`sample_size` rows. The values are stored prices (`percentile_disc`), not
interpolations. `base_fee_per_gas` is the anchor block's.

`GetOPDeposit` reads one OP Stack deposit by its L2 transaction hash.
`ListOPDeposits` pages deposits by L1 block and L2 hash and filters by L1
origin, L1 block range and L1 transaction hash; one L1 transaction can carry
several deposits. `ListTokenInventory` pages one token's NFT ids in numeric
order with their current owners, optionally one id; burned ids, owned by the
zero address, are not listed. These tables are CURRENT
and not history-partitioned: a deposit remains readable after its L2
transaction is pruned. On a chain without the OP Stack the deposit reads are
empty.

## Admission and response ownership

V2 has four active application leases and at most 32 waiting requests. Its
nonblocking transport Tap reserves an active or waiting slot before decoding
and starts the original five-second context, bounded by any shorter caller
deadline. Waiting happens in the per-RPC dispatch goroutine before generated
request decoding; it never blocks the connection I/O goroutine or resets that
deadline. A full queue is `RESOURCE_EXHAUSTED / READ_BUDGET_EXCEEDED`.
Canceled or unadmitted requests are rejected by a fixed-method registration
guard **before** the generated decoder, even if their bytes are already buffered.

An active lease also owns its encoded response buffers. Handler return, RPC End
or expiration of the call deadline alone cannot release an outstanding encoded
payload. Release occurs exactly once after RPC End and either the final buffer
Free or terminal connection End. This caps active encoded payload reservations
at four times 16 MiB; decoded request reservations are at most four times 4 MiB.
The waiting slots do not decode application requests. The lease also covers
bounded fact construction and serialization. HTTP/2 transport bookkeeping,
transient runtime allocations and dead-connection objects awaiting garbage
collection are not an instantaneous RSS bound. A stalled connection can retain
its four charged payloads beyond the deadline; its closed transport cannot send
them, and connection End plus RPC End permits logical lease reuse. Buffer Free
still drops its references when physical cleanup follows. No handler-end or
TTL-only release admits another payload while the old live transport owns one.
V1 keeps its existing admission, contexts, decoder and codec behavior.

The database shared session history gate is acquired **before BEGIN**, using
`BeginHistorySnapshotWithLimits(ctx, 1s, 3s)` under the original call deadline.
This gives a one-second lock/pool wait and three-second statement timeout,
including a one-second transaction lock timeout; existing stricter nonzero
operator limits are preserved. A shorter caller deadline
still wins. The wipe marker is checked inside the resulting RR snapshot.
PostgreSQL TRUNCATE is not MVCC safe for a pre-wipe snapshot, so taking a
transaction advisory lock after BEGIN is insufficient. Cleanup rolls back
before unlocking and discards a connection whose bounded cleanup fails.

Focused transport validation covers an eight-request legitimate burst, all 32
waiting slots and a full queue, cancellation without slot leaks, pre-decode
rejection of buffered requests, the unchanged original deadline, send buffers
retained after handler End and TTL, final Free/connection cleanup, and V1
isolation. These tests exercise transport mechanics separately from the real
PostgreSQL paging contract; no replacement paging service supplies their data.

## Fixed resource bounds

| Bound | Maximum |
|---|---:|
| Entire call, including coverage proof and commit wait | 5 seconds |
| SQL statement | 3 seconds |
| SQL lock wait | 1 second |
| Request bytes | 4 MiB |
| Response bytes | 16 MiB |
| Individual fact field | 2 MiB |
| Total result/scanned candidate rows | 20,000 |
| Target addresses or items in a typed set | 4,096 |
| Combined destination intervals and exact creations | 16,384 |
| Batch parents | 256 |
| Each child family per parent | 20,000, also subject to global rows/bytes |
| Exact counterparties | 4,096 |
| History buckets | 1,000 |
| History blocks examined (unfiltered HOUR) | 1,500,000 |
| History transactions examined (SQL-decided filter) | 250,000 |
| `any_indexed_topic` block range without a transaction selector | 1,000 blocks |
| Daily statistics range | 3,660 days |
| Gas price sample | 10,000 transactions |

Hash, address and token filters on transactions, token transfers and internal
calls run in the SQL query, so the scanned-row budget counts rows that already
match them. A
transaction `any_party` filter also passes contract creations to the exact
created-contract check, because that address is resolved per row.

A parent consumes one global result row, so one batch parent cannot carry
20,000 child rows in addition to itself. Excessive batch children produce
`CHILD_LIST_TOO_LARGE`. Count execution stops with `COUNT_BUDGET_EXCEEDED` if
its exact count cannot be obtained within the fixed count/SQL budget. Filter
limits are checked before expensive work. Fixed SQL projections check fact byte
lengths and return an oversized marker instead of transferring an over-limit
field. Counts retain only a bounded match tally; batches and search share their
row and byte budget across their fixed queries. Caller cancellation propagates to
pgx. Timeout or uncertain read-commit completion never returns usable data.

## Error contract

Errors use `google.rpc.Status` and `google.rpc.ErrorInfo`, domain `indexer.ops`.
Reasons and metadata are fixed, sanitized values; never raw SQL or credentials.

| gRPC status | ErrorInfo reason |
|---|---|
| UNAVAILABLE | INDEXER_BEHIND, DATASET_UNAVAILABLE |
| ABORTED | CHAIN_REORGED, DATASET_EPOCH_CHANGED, INDEX_RUN_CHANGED |
| OUT_OF_RANGE | HISTORY_PRUNED; metadata history_from_block |
| NOT_FOUND | OBJECT_NOT_FOUND |
| DATA_LOSS | INCONSISTENT_DATA |
| RESOURCE_EXHAUSTED | COUNT_BUDGET_EXCEEDED, CHILD_LIST_TOO_LARGE, READ_BUDGET_EXCEEDED |
| INVALID_ARGUMENT | FILTER_SET_TOO_LARGE, INVALID_READ_CONTEXT, INVALID_KEY, INVALID_FILTER |
| DEADLINE_EXCEEDED | READ_DEADLINE_EXCEEDED |

Consumers treat these reasons as protocol, not strings from an upstream
failure. OPS maps unavailable and inconsistent-data errors to its fixed
Explorer-unavailable response. A viewer not authorized for an object gets the
same opaque result for not-found, pruned and node-sourced data. Count visibility
is authorized separately from exact count computation.

## Dataset identity and restoration

Migration 038 creates singleton `indexer_dataset_metadata`, with a random UUID
`dataset_epoch`, decimal `chain_id` and 32-byte `genesis_hash`. Node-derived
identity must be initialized before V2 traffic; a conflicting identity is not
silently accepted. At startup the indexer reads the chain ID and genesis from
the configured node. A verified conflict with the indexed dataset stops the
process. When the node cannot answer yet, the indexer retries every 15 s while
V2 calls return `UNAVAILABLE / INDEXER_BEHIND`; ingest and the V1 API run
meanwhile. Restarts preserve the epoch. Wipes and FORCE_REINDEX rotate
the epoch atomically before destructive data changes can be served.

A backup restore must rotate the epoch while API traffic is disabled, then
validate trusted network identity before traffic resumes. Restoring an identical
backup also restores its old UUID; the database cannot automatically detect
that event from the UUID alone. The operator restore command is therefore part
of the restoration protocol. An epoch is not an authorization token.

## Seek indexes and upgrade

Migration 040 adds exact C-collation seek indexes on the existing transaction,
internal-frame, catalog, address and current-balance tables. It also indexes the
contract-creation lookup. Existing unique block/log/transfer keys are reused.
These indexes add disk usage and write maintenance; they introduce no new state
tables or projections.

The migration runs transactionally during startup. Its one-second lock timeout
bounds lock acquisition; it does **not** bound the write-blocking build after the
lock is acquired. Drain indexing writers and plan a maintenance window for a
populated database. PostgreSQL does not support `CREATE INDEX CONCURRENTLY` on a
partitioned parent. Large deployments can prebuild ordinary-table indexes
concurrently and plan per-partition concurrent builds with parent attachment
before applying this migration. Existing valid named indexes are reused. Do not
resume the upgraded process until migrations complete. Newly created history
partitions inherit the parent seek indexes.

One-time startup cost: on PostgreSQL 15 with 1M transactions and 100k addresses,
migrations 039 and 040 build their indexes in about 1.2 s, during which the
indexer serves no gRPC and ingests nothing; expect roughly 8–10 s at 7M
transactions.

## Validation

`internal/grpcserver/v2_contract_test.go` and
`internal/grpcserver/v2_superset_contract_test.go` exercise the production gRPC
server against a real migrated PostgreSQL container. They cover typed paging,
same-block ties, partial-batch resume, snapshot exclusion, physical gaps, epoch
and anchor changes, prune precedence, empty sets, explicit filtering, exact
intervals/counts, input ordering, null facts, batch cap recovery, history
buckets at the prune and index floors, and the statistics, deposit and
inventory reads. No fake
paging service stands in for the Indexer. Buf lint and PACKAGE-level breaking
checks cover the protocol alongside those behavioral tests.
