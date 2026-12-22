# ops-indexer API design

Conventions for `chain_indexer.v1.IndexerService`. This document is the reference for consumer implementers and for future API changes. Breaking changes require a new package version (`v2`), never a mutation of `v1`.

## Trust model

The indexer is **not a security layer.** It returns whatever is requested. Authentication, authorization, privacy filtering, and redaction are consumer concerns.

In the Open Privacy Suite deployment:
- The indexer listens on a trusted Docker / k8s network only.
- Open Privacy Suite is the sole authorized consumer and applies per-viewer redaction before serving data to clients.

In the standalone ops-explorer deployment:
- The indexer serves the ops-explorer api directly.
- Data is public by intent; no redaction happens.

The indexer does not do tenant-aware access control, rate limiting, or audit logging on its own. Consumers apply those concerns.

## Versioning

- Package `chain_indexer.v1` is the stable contract. Once shipped, message fields may only be added, never removed or renamed in place.
- Field numbers are immutable. Deleted fields are reserved, not reused.
- Deprecated fields are marked `[deprecated = true]` but remain on the wire indefinitely within a major version.
- Breaking changes go to `chain_indexer.v2`. The indexer may serve both versions in parallel for a deprecation window; see the release notes of the first v2 release for the cut-off.
- CI enforces non-breaking changes via `buf breaking --against '.git#branch=main'`.

### Moving from V1 to V2

Every V1 read has a V2 equivalent ([API-v2.md](API-v2.md)) within V2's fixed resource bounds. V2 takes typed bytes instead of hex strings, pages by key only (no offsets or numbered pages), and answers an exact result or a typed error, `COUNT_BUDGET_EXCEEDED` past a bound. One bound decides a V1 read: unfiltered `HOUR` history examines at most 1,500,000 blocks, V1's 168-hour window on a chain of up to 2 blocks per second.

| V1 RPC | V2 equivalent |
|---|---|
| `GetBlock`, `ListBlocks` | `GetBlock`, `ListBlocks` |
| `GetLatestBlockNumber`, `GetSyncStatus` | `GetChainView` (`safe_head`, `latest_indexed`, `lowest_indexed`, `last_finalized`, `last_verified`, `is_syncing`, `backfill_complete`, `pruned_through_timestamp`) |
| `BatchGetBlockTransactionCounts` | `Block.transaction_count` from `ListBlocks` over the block range or `GetBlock`; `CountTransactions` with a block range for a filtered count |
| `GetTransaction` | `GetTransaction` |
| `ListTransactions`, `ListTransactionsPaginated` | `ListTransactions`; totals from `CountTransactions` with the same filter |
| `BatchGetAddressTransactionCounts`, `GetAddress`, `ListAddresses` | `ListAddresses` with an address set (`Address.transaction_count` and the other counters) |
| `ListLogs` | `ListLogs`, `CountLogs` |
| `GetToken`, `ListTokens` | `ListTokens` (an address set for one token) |
| `GetContract` | `ListContracts` with a one-address set |
| `ListTokenTransfers`, `ListAllTokenTransfers` | `ListTokenTransfers` (no filter for the whole feed), `CountTokenTransfers` |
| `ListTokenHolders` | `ListHolders` |
| `ListTokenInventory` | `ListTokenInventory` |
| `ListTokenBalances`, `BatchGetTokenBalances` | `ListBalances` |
| `ListInternalTransactions` | `ListInternalTransactions` |
| `GetChainStats` | `GetChainStats` |
| `GetTransactionHistory` | `GetTransactionHistory` with an explicit time range, optionally filtered (unfiltered `HOUR`: at most 1,500,000 blocks); `GetDailyStats` for the ingest-maintained day rows |
| `GetGasPrices` | `GetGasPrices` (stored percentile values, not interpolated) |
| `GetDailyStats` | `GetDailyStats` |
| `Search` | `Search` |
| `GetOPDeposit` | `GetOPDeposit` by L2 transaction hash; `ListOPDeposits` with `l1_transaction_hash` by L1 hash (one L1 transaction can carry several deposits) |
| `ListOPDeposits` | `ListOPDeposits` (`by_from` → `l1_origins`) |

## Pagination

Two modes.

### Cursor pagination (default)

Use for:
- Feeds ordered by block number / timestamp descending (blocks, transactions, logs, transfers).
- Index lookups by address (tx lists per address, transfer lists per address).

```proto
message PageRequest {
  int32 page_size = 1;  // 0 = server default; see complete lists below
  string cursor = 2;    // empty = first page
}
message PageResponse {
  string next_cursor = 1;  // empty = last page
}
```

- `cursor` is **opaque**. Server encodes; clients pass back verbatim.
- Every continuation binds the complete unique sort key, canonical filters/order, and selected dataset identity. Changing a filter or replaying a cursor after a dataset wipe returns `InvalidArgument`; restart without a cursor. Old unbound cursors also require a restart. Clients must not parse or mutate cursors.
- `page_size` is clamped at server-configured caps (typical cap: 100).
- Clients traversing backwards from `next_cursor` must re-issue the original request with the new cursor — there is no reverse mode.

### Complete lists for unpaged requests

A request that sends no page (`page` unset, or `page_size` 0 with an empty
`cursor`) to one of these bounded lists gets the whole list in one response:

- `ListLogs`, `ListTokenTransfers` and `ListInternalTransactions` filtered by `by_tx_hash`.
- `ListInternalTransactions` filtered by `by_block` (number or hash).
- `ListTransactions` filtered by `by_block` (number or hash), including a pruned block served from the node.
- `ListTokenBalances`.

The response holds every matching row, read in one snapshot and in the list's
order (see [Sort order and filters](#sort-order-and-filters)). `next_cursor` is
empty, and `total_count`, where the response has one, is the number of rows.
Other filters on the request still apply.

The list is complete or the call fails. Over 20,000 rows, or over a 16 MiB
response (or the configured send limit, if that is lower), it fails with
`ResourceExhausted`, `ErrorInfo` reason `CHILD_LIST_TOO_LARGE` in domain
`indexer.ops`, the same refusal as v2's `BatchGetTransactions`. It never
returns a truncated list. A complete read can also exceed the statement work
limit, which returns `ResourceExhausted` without that reason. On either, page
instead: a `page_size` above 0 or a `cursor` pages these lists exactly as
above. A client that reads complete lists must accept responses up to 16 MiB;
gRPC clients commonly default to a 4 MiB receive limit.

Every other filter keeps the default page size when unpaged. Pruning answers
as it does for a first page: a block number below the floor returns
`HISTORY_PRUNED` (a block hash below it, `NotFound`); for `by_tx_hash` lists,
see [History retention](#history-retention).

### Numbered-page compatibility

The existing `OffsetPageRequest`/`OffsetPageResponse` names and original fields
remain wire compatible for `ListAddresses`, `ListTokens`, `ListTokenHolders`,
`ListTokenInventory`, `ListAllTokenTransfers` and `ListTransactionsPaginated`.
All database traversal uses keysets, including old numbered-page calls.

```proto
message OffsetPageRequest {
  int32 page_size = 1;
  int32 page = 2;  // 1-based; 0 means 1
  string cursor = 3; // takes precedence over page
}
message OffsetPageResponse {
  int32 page = 1;
  int32 page_size = 2;
  int64 total_items = 3;
  string next_cursor = 4;
}
```

Continue with `next_cursor` for efficient sequential traversal. A page-only
request serves any ordinal page, as numbered pages always did: it skips the
preceding rows on the server, so a deep page costs in proportion to its depth.
A page past the end is empty; it never substitutes page 1. Each SQL statement
has a five-second work limit; a page too deep to reach within it returns
`ResourceExhausted`. Page size uses the same configured cap as cursor lists;
negative page or page size is invalid.

`total_items` retains the endpoint's existing count meaning. In particular,
the unfiltered transaction and transfer feeds retain cumulative chain totals
when available, including pruned history; filtering by a token standard counts
retained transfers. Current token, holder, inventory and address catalogs use
their current counts. Totals are not a claim that older pruned rows are readable.

### Filter-wide counts on cursor list endpoints

`ListLogs`, `ListTokenTransfers`, and `ListInternalTransactions` stay
cursor-paginated, but each response also carries a `total_count` (int64) — the
exact number of rows matching the request filter, ignoring pagination — so
consumers can render a true "showing N of M". It is the count for the active
filter (e.g. all logs for `by_address`, all transfers of a `by_token`, every
log of a `by_tx_hash`), independent of `page_size`.

### Sort order and filters

Every list uses a unique seek key. The global transaction feed orders by
`(block_number DESC, tx_index DESC, hash DESC)`; a block's transactions keep
`(tx_index ASC, hash ASC)`. Historical log/transfer feeds order by descending
block and log index, then hash and row id; a transaction's children keep ascending
log index. Internal calls by transaction keep ascending trace address; their
address feed keeps descending block/id, with hash/trace tie-breakers. Tokens sort
by holder count descending then address ascending; addresses by transaction
count descending then address ascending; holders by numeric balance descending
then address ascending; NFT inventory by numeric token id ascending. An
address's balances sort by numeric balance descending then token address
ascending, and leave out zero balances (a `token_address` lookup returns that
one current balance, zero included); OP deposits by L1 block descending then L2
hash descending.

Transaction category/status/time/block filters and address direction are
applied together. Log and transfer filters also combine with AND on every
branch. All V1 block/time ranges are half-open `[from,to)`. Unknown enum values
are rejected. Native-balance address sorting and OP deposit `by_to` are explicitly
unsupported and return `InvalidArgument`; the schema stores no OP destination.
The optional archive-node transaction fallback supports block/status/time
filters and pagination, but rejects category filtering because those categories
are materialized by indexing and are unavailable in that fallback.

All `List*` RPCs accept continuations, including by-transaction/by-block child
lists and token balances. `Search` remains bounded autocomplete (at most 20
suggestions of each kind), not a pageable enumeration API. Its deterministic
suggestions do not promise exhaustive search results. Exact lookups, explicit
batch requests and bounded chart windows are also not list-pagination APIs.
The separately versioned V2 service defines exhaustive indexed search and new
query shapes; those shapes do not change V1 requests.

## Scalar conventions

### Addresses and hashes

- Lowercase hex with `0x` prefix.
- Addresses: 42 chars including `0x`. Case is always lowercase in responses; requests are normalized server-side (clients may send EIP-55 checksum case or uppercase without issue).
- Transaction / block hashes: 66 chars including `0x`.
- Topic values: 66 chars.
- Indexer never emits a mixed-case address; consumers rendering EIP-55 checksums do the conversion themselves.

### Big integers

- Values that can exceed `uint64` (wei, total supply, big token balances) use `BigInt { string value = 1 }` with a decimal-string representation.
- Empty `BigInt.value` means "unknown" or "not populated." Consumers MUST distinguish empty from `"0"` — they are different.
- Clients should parse into their language's arbitrary-precision integer type.

### Timestamps

- All timestamps are UTC `google.protobuf.Timestamp`.
- Block timestamp is the header timestamp (seconds since epoch at 1 s resolution as emitted by the chain). The indexer does not round or re-timestamp.

### Nullable / optional fields

proto3 semantics by default — unset primitive fields default to zero / empty. Where this is ambiguous (e.g., distinguishing "not populated" from "zero"), the proto uses an explicit sentinel documented in the field comment. Notable cases:

- `Transaction.to` — empty string means "contract creation".
- `Transaction.contract_address` — populated only on contract-creation txs.
- `Transaction.effective_gas_price` — empty `BigInt` on failed / pre-1559 txs.
- `Block.base_fee_per_gas` — empty on pre-EIP-1559 blocks.
- `Contract.proxy_implementation` — empty when `is_proxy == false`.
- `Address.native_balance` — empty when the indexer is not configured to track native balances.

## Filter semantics

- Filters on a request are ANDed. There is no OR builder and no free-form `where` string.
- When the proto uses `oneof` for mutually exclusive filters (e.g., `ListTransactionsRequest.filter`), exactly one option is allowed.
- Filters that require at least one criterion (e.g., `ListLogsRequest`) return `InvalidArgument` if none is provided. This prevents accidental full-table scans.

## History retention

With `PRUNE_RETAIN_BLOCKS` set (0 = off, the default), the indexer keeps only that many blocks of history (blocks,
transactions, logs, token transfers, internal transactions, balance history) below its head and drops older ranges.
Current state (addresses, tokens, holders, balances, NFT inventory, contracts, daily stats) is never pruned.

Retention keeps every UTC day that a reorg can reach whole, because reverting a block recounts its day's daily stats
from the day's first block. A range is dropped only once all of its blocks are older than the UTC day of the block
12,800 below the head, so up to one day plus one partition more is kept than `PRUNE_RETAIN_BLOCKS`. On a chain that
makes more than `PRUNE_RETAIN_BLOCKS` blocks a day, ranges are dropped once a day, a day's worth in one pass. A
database that a build without this rule pruned into a UTC day the reorg window reaches prunes nothing more until the
block 12,800 below the head is on a later day, that is, until the head is 12,800 blocks past the end of that day; until
then a reorg into that day still stops ingest. The indexer logs a warning naming the day when retention starts.

Reading the history tables with SQL: since migration 014 each is partitioned by block, and a view or foreign key
created on one before 014 is bound to its first partition, `<table>_legacy`. From the first cut on such a view sees
no new block, and retention keeps the legacy range on disk, detached, while anything depends on it: it logs the
objects, at the cut and at every pass. Re-create them on `<table>` and the next pass drops the range.

`GetChainStats` reports the watermark: `pruned_through_block` is the newest pruned block (every block at or below it
is gone; 0 = nothing pruned) and `pruned_through_timestamp` its timestamp (unset when nothing is pruned). With nothing
pruned, every call behaves as before.

**`OutOfRange / HISTORY_PRUNED`** answers explicit block targets at or below
the watermark. `ErrorInfo` uses domain `indexer.ops` and metadata
`history_from_block` containing the first retained block.

Historical lists read the authoritative floor and their rows in one read-only
repeatable-read transaction, and filter out older rows even before partition
detach. A range crossing the floor returns retained rows, with an opaque
terminal continuation. Consuming that continuation returns `HISTORY_PRUNED`
and the freshly read floor. Pruning between pages also returns the explicit
error when the saved position was removed. A numbered-page request reaching
removed history returns the same error. A fully retained bounded range ends
normally. Current token/holder/inventory/address/balance catalogs are unrelated
to historical pruning and never get a synthetic pruned ending.

**Hash lookups stay `NotFound`.** `GetBlock` by hash and `GetTransaction` cannot
tell a pruned entity from one that never existed; while anything is pruned,
the message ends with `(history at or below block W is pruned)`.

**`by_tx_hash` lists** (`ListLogs`, `ListTokenTransfers`,
`ListInternalTransactions`) decide by the transaction, in the same snapshot as
their rows, paged or unpaged. A retained transaction (its block at or above the
floor) gets its whole list: an empty list with `total_count` 0 when it has no
such rows, and a last page without a continuation. A pruned transaction returns
`HISTORY_PRUNED`. So does a hash the index does not hold while anything is
pruned, because it cannot be told from a pruned transaction. With nothing
pruned, an unknown hash returns an empty list.

**With `PRUNED_LOOKUP=true`** explicit pruned targets may be served from the
node: `GetBlock`, `GetTransaction`, and `ListTransactions` by block preserve the
existing fallback, with `x-indexer-source: node`. A failed/busy node lookup
returns `Unavailable`. A node-backed transaction continuation also binds that
block's hash to the selected dataset.

**Totals count pruned history**, from counters the writer keeps (never a `COUNT(*)` over retained rows):

- `GetChainStats` totals, `GetAddress`, `BatchGetAddressTransactionCounts`, `GetToken`.
- `ListTransactionsPaginated` `total_items` (`transactions_total`), when no hidden tx types are configured.
- `ListAllTokenTransfers` `total_items` without a `token_type` filter (`transfers_total`).
- `ListTokenTransfers` `by_token` `total_count` (`tokens.transfer_count`).
- `ListTokenTransfers` `by_address` `total_count` (`address_stats.token_transfer_count`) and
  `ListInternalTransactions` `by_address` `total_count` (`address_stats.internal_tx_count`). Each counts a transfer or
  internal call once per address, whichever sides it is on, so `total_count` equals the rows the list returns.
  **Correction:** before migration 017 a self-transfer or self-call counted twice, here and in `GetAddress`; 017 subtracts
  the extra side from existing rows (it refuses on a pruned database).
- `GetAddress` and `BatchGetAddressTransactionCounts` transaction counts (`address_stats.tx_count`): one per
  transaction the address sent, received or took part in through a Transfer event, as `ListTransactions` `by_address`
  returns them. **Correction:** a self-send used to count twice, and an address in Transfer events of several
  transactions of one block once; rows written before this build keep the old count until they are recounted.
- `GetAddress` `tx_count_out` (`address_stats.sent_count`, migration 025): transactions of types 0-4 sent by the
  address. On chains with system or deposit transaction types, such as OP Stack (126) and Arbitrum (100-106), it can be
  below `eth_getTransactionCount`, since some of those raise the sender's nonce too. It was always 0;
  rows written before 025 read 0 until the ledger reconciliation recounts them. `tx_count_in` is now the rest of the
  address's transactions (received, in a Transfer event, or sent of another type), so `tx_count_in + tx_count_out` is
  its transaction count, each transaction once; a self-send counts in `tx_count_out` only. **Change:** `tx_count_in`
  carried the full transaction count before, so a consumer that summed the two counted every sent transaction
  twice.
- The zero address keeps no transfer count (mints and burns): `ListTokenTransfers` `by_address` `total_count` and
  `GetAddress` `token_count` are 0 for it, and its `GetAddress` transaction count leaves out mint and burn transactions
  it is not the sender or recipient of.
- `ListTokenHolders` (`tokens.holder_count`), `ListTokens`, `ListAddresses`, `ListTokenInventory`, `GetDailyStats`:
  current state, unaffected by pruning.
- `GetDailyStats` `new_addresses`, `new_contracts`, `cumulative_addresses`, `cumulative_contracts` count an address on
  the day of the block it was first seen in. **Correction (migration 021):** they compared that block number with epoch
  seconds, so `new_addresses` and `new_contracts` were 0 on every day and the cumulative columns counted every address
  known when the row was written. 021 rewrites every stored day (it refuses on a pruned database); values can rise or
  fall per day, and the cumulative columns now grow day by day to the totals in `GetChainStats`.

**Within retention** (counts or rows limited to retained history):

- `ListLogs` `total_count` by address, by topic0, by address + topic0, and by range.
- `ListAllTokenTransfers` `total_items` when filtered by `token_type`.
- `ListTransactionsPaginated` `total_items` when hidden tx types are configured.
- `GetTransactionHistory` `HOUR` buckets when the retention window is shorter than 168 h.
- `Search` block and transaction suggestions.
- `by_tx_hash` lists (`ListLogs`, `ListTokenTransfers`, `ListInternalTransactions`): their `total_count` is the row
  count of a retained transaction; a pruned or (while anything is pruned) unknown one returns `HISTORY_PRUNED`.
- `GetGasPrices` samples the latest 10,000 transactions; a window holding fewer samples fewer.
- The rows of every list: they end at the watermark.

## Stats backfill

A deployment that starts at `START_BLOCK` > 0 with `PRUNE_RETAIN_BLOCKS` > 0 has no history below `START_BLOCK`:
everything below it is pruned from day one (`GetChainStats` `pruned_through_block` = `START_BLOCK` − 1). Its totals
still cover the whole chain. A stats backfill walks `[0, START_BLOCK)` on the node and adds what those blocks
contributed to every counter, current balance and current state, without storing their history rows. Startup
refuses a `START_BLOCK` whose day is not entirely below the reorg floor (12,800 blocks below the node head).

While it runs, `GetChainStats` reports `stats_incomplete` = true and `stats_backfilled_through_block`. It runs until
every block is counted and every balance those blocks touched is read at the node's latest block; the reads can
outlast the counting. These are partial until it completes:

- `GetChainStats` totals; `GetAddress` and `BatchGetAddressTransactionCounts` counts and first/last seen blocks.
- `GetToken` (transfer count, supply, holder count, creation block and transaction).
- `ListTokenTransfers` `by_token` / `by_address` and `ListInternalTransactions` `by_address` `total_count`;
  `ListTransactionsPaginated` and `ListAllTokenTransfers` `total_items`.
- `ListTokenHolders`, `ListTokens`, `ListAddresses` (ordered by transaction count), `ListTokenInventory` (owners).
- `GetDailyStats`: daily_stats starts on a day after `START_BLOCK`'s, once catch-up has stored that day's blocks, so
  the days before its first are absent until the backfill completes. On every day served, the `cumulative_*` columns
  and the address columns (`new_addresses`, `new_contracts`, `cumulative_addresses`, `cumulative_contracts`) leave
  out what the backfill has not yet counted.
- `GetTransactionHistory` `DAY` and `WEEK` buckets: built from daily_stats, so absent or partial as above.
- `Search` address suggestions (ordered by transaction count).

## Error model

Standard gRPC status codes:

| Code | When |
|---|---|
| `OK` | Success. |
| `NotFound` | Entity does not exist in the index (e.g., `GetBlock` on an unseen number). |
| `InvalidArgument` | Malformed address / hash / cursor, missing required filter, page size out of range. |
| `OutOfRange` | `HISTORY_PRUNED`: explicit target or continuation reached removed history, with the first retained block in `ErrorInfo` (see [History retention](#history-retention)). |
| `Unavailable` | Feature gated off for this indexer's chain (e.g., OP-Stack RPCs on a non-OP chain), or indexer is still syncing through startup. |
| `FailedPrecondition` | Indexer is not yet ready to serve (e.g., migration not applied, DB unreachable). |
| `ResourceExhausted` | Server-side cap hit (rare; typically a symptom of a client not using pagination). An unpaged complete list over its row or size cap returns reason `CHILD_LIST_TOO_LARGE` (see [Complete lists for unpaged requests](#complete-lists-for-unpaged-requests)); page it instead. |
| `Internal` | Bug. Consumer should surface opaque error to users. |

The indexer never puts PII or DB internals into error messages. Messages are short and enum-like (e.g., `"cursor malformed"`, `"page_size exceeds cap"`).

## Trust model implications for the API surface

A few concrete design choices flow from "indexer is not a security layer":

- **No `viewer` field on any request.** The indexer has no concept of who is asking. If a consumer needs per-viewer filtering, it does that filtering after receiving the response.
- **No redaction.** `Transaction.from`, `Address.address`, `Log.address` are always the real values. Pseudonyms and address masking are Open Privacy Suite's layer.
- **No ACL checks.** Any consumer with gRPC access can read any data.
- **No audit logging of consumer reads.** Consumers run their own audit pipelines. The indexer may log at the method level for operational observability, but not for compliance.

## Out of scope (and why)

These are **deliberately not** in v1:

- **Subscriptions / streaming.** Deferred until product confirms WS is a requirement. See RD-855 rationale.
- **Contract ABI, source code, verified flag.** Not chain data. Lives with ops-explorer's api in standalone mode; absent in privacy mode by product decision.
- **Price history time series for tokens.** Price is pulled from external feeds (CoinGecko, etc.) by consumers; the indexer carries only a single current `price_usd`.
- **Cross-chain queries.** One indexer instance indexes one chain. Multi-chain deployments run multiple indexers.
- **Mutations / writes.** No RPC writes. The indexer's own workers are the only writers to its DB.

## Hot path performance expectations

The following RPCs are called on every common UI load and have strict latency targets:

| RPC | Target p99 on a warm cache |
|---|---|
| `GetLatestBlockNumber` | < 5 ms |
| `GetChainStats` | < 10 ms (server-cached) |
| `GetBlock` | < 10 ms |
| `GetTransaction` | < 15 ms |
| `ListBlocks` (first page, page_size=25) | < 30 ms |
| `ListTransactions` (first page, page_size=25, no filter) | < 40 ms |
| `GetAddress` | < 20 ms |
| `Search` | < 50 ms |

These are internal targets for the indexer implementation. Consumers should add their own caching where appropriate.

## Consumer integration notes

### Open Privacy Suite

- Drops direct SQL to the chain-data DB. Replaces `internal/explorer/store.go` with a thin gRPC client.
- `RedactionEngine` redacts gRPC responses (mutates addresses / values / logs in-place on the response objects) before serializing to JSON for the client.
- A feature flag controls cutover during Phase 3; both code paths exist side-by-side briefly.

### ops-explorer (standalone mode only)

- api service calls the indexer for chain data and merges with its own small DB for verification metadata (ABI, source, verified).
- WS hub is deleted in Phase 4. No replacement in v1.
- `public-api` service is consolidated into `api` with a middleware differentiating authed / anonymous requests; both paths go through the same gRPC client.

### Privacy-mode deployment

- ops-explorer api, ops-explorer's own postgres, and ops-explorer's own indexer are **not deployed**.
- ops-explorer frontend nginx routes `/api/*` to Open Privacy Suite. `/ws` returns 404.
- Indexer listens on the trust network; Open Privacy Suite's backend is the only consumer.
