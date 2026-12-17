package grpcserver

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"reflect"
	"sort"
	"strconv"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	indexerv1 "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v1"
	"github.com/gateway-fm/chain-indexer/internal/db"
	"github.com/gateway-fm/chain-indexer/internal/nodelookup"
	"github.com/gateway-fm/chain-indexer/internal/rpc"
	"github.com/gateway-fm/chain-indexer/pkg/eth/common"
	"github.com/gateway-fm/chain-indexer/pkg/eth/hexutil"
	"github.com/gateway-fm/chain-indexer/pkg/eth/rpclient"
)

// completeListRows is more than both the default page (25) and the page cap
// (100), so a list that silently pages is caught by its length.
const completeListRows = 130

const (
	completeAcct  = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	completeToken = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	completeTopic = "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
)

// seedCompleteLists gives transaction txHash(5) in block 5 completeListRows
// logs, token transfers and internal calls, gives block 5 completeListRows
// transactions, and gives completeAcct completeListRows token balances. Rows
// are inserted in descending key order, so a list ordered by row id instead
// of its documented key comes back reversed.
func seedCompleteLists(t *testing.T, h *testHarness) {
	t.Helper()
	ctx := context.Background()
	for i := completeListRows - 1; i >= 0; i-- {
		counterparty := fmt.Sprintf("0x%040x", 0x20000+i)
		if _, err := h.pool.Exec(ctx, `INSERT INTO logs(tx_hash,log_index,address,topic0,data,block_number) VALUES($1,$2,$3,$4,'0x',5)`, txHash(5), i, completeAcct, completeTopic); err != nil {
			t.Fatal(err)
		}
		if _, err := h.pool.Exec(ctx, `INSERT INTO token_transfers(tx_hash,log_index,token_address,from_address,to_address,value,block_number,transfer_type,token_type) VALUES($1,$2,$3,$4,$5,100,5,'transfer','ERC20')`, txHash(5), i, completeToken, completeAcct, counterparty); err != nil {
			t.Fatal(err)
		}
		if _, err := h.pool.Exec(ctx, `INSERT INTO internal_transactions(tx_hash,block_number,trace_address,from_address,to_address,value,call_type) VALUES($1,5,$2,$3,$4,0,'call')`, txHash(5), fmt.Sprintf("0/%03d", i), completeAcct, counterparty); err != nil {
			t.Fatal(err)
		}
		if _, err := h.pool.Exec(ctx, `INSERT INTO token_balances_current(address,token_address,block_number,balance) VALUES($1,$2,5,$3::numeric)`, completeAcct, completeBalanceToken(i), completeBalance(i)); err != nil {
			t.Fatal(err)
		}
		// Spent-out holdings stay in the table at zero; the list leaves them out.
		if i < 10 {
			if _, err := h.pool.Exec(ctx, `INSERT INTO token_balances_current(address,token_address,block_number,balance) VALUES($1,$2,5,0)`, completeAcct, fmt.Sprintf("0x%040x", 0x40000+i)); err != nil {
				t.Fatal(err)
			}
		}
		// seedChain already stored tx_index 0 of block 5.
		if i > 0 {
			if _, err := h.pool.Exec(ctx, `INSERT INTO transactions(hash,block_number,block_timestamp,tx_index,from_address,to_address,value,gas_used,gas_price,tx_type,input_data,status) VALUES($1,5,1700000005,$2,$3,$4,0,21000,1,0,'0x',1)`, fmt.Sprintf("0x%064x", 0x50000+i), i, completeAcct, counterparty); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func completeBalanceToken(i int) string { return fmt.Sprintf("0x%040x", 0x30000+i) }

// completeBalance is token i's balance: 1 to 50 with ties, so numeric order
// differs from text order, and one balance above 2^64.
func completeBalance(i int) string {
	if i == 0 {
		return "1000000000000000000000000000000"
	}
	return strconv.Itoa((i*37)%50 + 1)
}

// completeBalanceOrder is the holdings in list order: largest balance first,
// token address ascending among equal balances.
func completeBalanceOrder() []string {
	idx := make([]int, completeListRows)
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool {
		x, _ := new(big.Int).SetString(completeBalance(idx[a]), 10)
		y, _ := new(big.Int).SetString(completeBalance(idx[b]), 10)
		if c := x.Cmp(y); c != 0 {
			return c > 0
		}
		return idx[a] < idx[b]
	})
	out := make([]string, len(idx))
	for i, j := range idx {
		out[i] = completeBalanceToken(j)
	}
	return out
}

// completeList is one bounded v1 list: fetch sends the given page (nil for
// none) and returns the row keys in response order, the next cursor and the
// total_count (-1 when the response has none).
type completeList struct {
	name  string
	want  []string
	fetch func(*indexerv1.PageRequest) ([]string, string, int64, error)
}

func completeLists(ctx context.Context, h *testHarness) []completeList {
	seq := func(format string) []string {
		out := make([]string, completeListRows)
		for i := range out {
			out[i] = fmt.Sprintf(format, i)
		}
		return out
	}
	balanceTokens := completeBalanceOrder()
	reversed := func(in []string) []string {
		out := make([]string, len(in))
		for i, v := range in {
			out[len(in)-1-i] = v
		}
		return out
	}
	byNumber := &indexerv1.ListTransactionsRequest_ByBlock{ByBlock: &indexerv1.ListTransactionsRequest_BlockFilter{Selector: &indexerv1.ListTransactionsRequest_BlockFilter_Number{Number: 5}}}
	byHash := &indexerv1.ListTransactionsRequest_ByBlock{ByBlock: &indexerv1.ListTransactionsRequest_BlockFilter{Selector: &indexerv1.ListTransactionsRequest_BlockFilter_Hash{Hash: fmt.Sprintf("0x%064x", 5)}}}
	txs := func(filter *indexerv1.ListTransactionsRequest_ByBlock) func(*indexerv1.PageRequest) ([]string, string, int64, error) {
		return func(p *indexerv1.PageRequest) ([]string, string, int64, error) {
			r, err := h.client.ListTransactions(ctx, &indexerv1.ListTransactionsRequest{Filter: filter, Page: p})
			if err != nil {
				return nil, "", 0, err
			}
			ids := []string{}
			for _, v := range r.Transactions {
				ids = append(ids, fmt.Sprint(v.TransactionIndex))
			}
			return ids, r.GetPage().GetNextCursor(), -1, nil
		}
	}
	internalsByBlock := func(filter *indexerv1.ListInternalTransactionsRequest_BlockFilter) func(*indexerv1.PageRequest) ([]string, string, int64, error) {
		return func(p *indexerv1.PageRequest) ([]string, string, int64, error) {
			r, err := h.client.ListInternalTransactions(ctx, &indexerv1.ListInternalTransactionsRequest{ByBlock: filter, Page: p})
			if err != nil {
				return nil, "", 0, err
			}
			ids := []string{}
			for _, v := range r.InternalTransactions {
				ids = append(ids, v.TraceAddress)
			}
			return ids, r.GetPage().GetNextCursor(), r.TotalCount, nil
		}
	}
	return []completeList{
		{"logs by tx", seq("%d"), func(p *indexerv1.PageRequest) ([]string, string, int64, error) {
			r, err := h.client.ListLogs(ctx, &indexerv1.ListLogsRequest{ByTxHash: txHash(5), Page: p})
			if err != nil {
				return nil, "", 0, err
			}
			ids := []string{}
			for _, v := range r.Logs {
				ids = append(ids, fmt.Sprint(v.LogIndex))
			}
			return ids, r.GetPage().GetNextCursor(), r.TotalCount, nil
		}},
		{"token transfers by tx", seq("%d"), func(p *indexerv1.PageRequest) ([]string, string, int64, error) {
			r, err := h.client.ListTokenTransfers(ctx, &indexerv1.ListTokenTransfersRequest{ByTxHash: txHash(5), Page: p})
			if err != nil {
				return nil, "", 0, err
			}
			ids := []string{}
			for _, v := range r.Transfers {
				ids = append(ids, fmt.Sprint(v.LogIndex))
			}
			return ids, r.GetPage().GetNextCursor(), r.TotalCount, nil
		}},
		{"internal txs by tx", seq("0/%03d"), func(p *indexerv1.PageRequest) ([]string, string, int64, error) {
			r, err := h.client.ListInternalTransactions(ctx, &indexerv1.ListInternalTransactionsRequest{ByTxHash: txHash(5), Page: p})
			if err != nil {
				return nil, "", 0, err
			}
			ids := []string{}
			for _, v := range r.InternalTransactions {
				ids = append(ids, v.TraceAddress)
			}
			return ids, r.GetPage().GetNextCursor(), r.TotalCount, nil
		}},
		{"transactions by block number", seq("%d"), txs(byNumber)},
		{"transactions by block hash", seq("%d"), txs(byHash)},
		// A block's internal calls keep row order (id), the order they were indexed.
		{"internal txs by block number", reversed(seq("0/%03d")), internalsByBlock(&indexerv1.ListInternalTransactionsRequest_BlockFilter{Selector: &indexerv1.ListInternalTransactionsRequest_BlockFilter_Number{Number: 5}})},
		{"internal txs by block hash", reversed(seq("0/%03d")), internalsByBlock(&indexerv1.ListInternalTransactionsRequest_BlockFilter{Selector: &indexerv1.ListInternalTransactionsRequest_BlockFilter_Hash{Hash: fmt.Sprintf("0x%064x", 5)}})},
		{"token balances", balanceTokens, func(p *indexerv1.PageRequest) ([]string, string, int64, error) {
			r, err := h.client.ListTokenBalances(ctx, &indexerv1.ListTokenBalancesRequest{Address: completeAcct, Page: p})
			if err != nil {
				return nil, "", 0, err
			}
			ids := []string{}
			for _, v := range r.Balances {
				ids = append(ids, v.TokenAddress)
			}
			return ids, r.GetPage().GetNextCursor(), -1, nil
		}},
	}
}

// A request without a page (no page, or page_size 0 and no cursor) gets the
// whole tx- or block-scoped list in one response, as v1 always returned it:
// every row in the list's order, total_count equal to the rows, no cursor.
func TestV1UnpagedBoundedListsAreComplete(t *testing.T) {
	h := newTestHarness(t)
	defer h.cleanup()
	ctx := context.Background()
	seedCompleteLists(t, h)
	for _, list := range completeLists(ctx, h) {
		want := list.want
		for _, unpaged := range []struct {
			name string
			page *indexerv1.PageRequest
		}{{"nil page", nil}, {"empty page", &indexerv1.PageRequest{}}} {
			t.Run(list.name+"/"+unpaged.name, func(t *testing.T) {
				ids, next, total, err := list.fetch(unpaged.page)
				if err != nil {
					t.Fatal(err)
				}
				if len(ids) != completeListRows {
					t.Fatalf("got %d rows, want all %d", len(ids), completeListRows)
				}
				if !reflect.DeepEqual(ids, want) {
					t.Fatalf("order = %v, want %v", ids, want)
				}
				if next != "" {
					t.Fatalf("complete list returned next cursor %q", next)
				}
				if total != -1 && total != completeListRows {
					t.Fatalf("total_count = %d, want %d", total, completeListRows)
				}
			})
		}
	}
}

// Explicit paging is unchanged: page_size pages (clamped at 100), a cursor
// alone pages at the default size, and walking the cursors yields the same
// rows in the same order as the complete list.
func TestV1PagedBoundedListsStillPage(t *testing.T) {
	h := newTestHarness(t)
	defer h.cleanup()
	ctx := context.Background()
	seedCompleteLists(t, h)
	for _, list := range completeLists(ctx, h) {
		t.Run(list.name, func(t *testing.T) {
			first, next, total, err := list.fetch(&indexerv1.PageRequest{PageSize: 25})
			if err != nil {
				t.Fatal(err)
			}
			if len(first) != 25 || next == "" {
				t.Fatalf("page_size 25: %d rows, next %q", len(first), next)
			}
			if total != -1 && total != completeListRows {
				t.Fatalf("total_count = %d, want %d", total, completeListRows)
			}
			// A cursor without a page_size pages at the default size.
			second, _, _, err := list.fetch(&indexerv1.PageRequest{Cursor: next})
			if err != nil {
				t.Fatal(err)
			}
			if len(second) != 25 {
				t.Fatalf("cursor-only page: %d rows, want the default 25", len(second))
			}
			clamped, _, _, err := list.fetch(&indexerv1.PageRequest{PageSize: 1000})
			if err != nil {
				t.Fatal(err)
			}
			if len(clamped) != 100 {
				t.Fatalf("page_size 1000: %d rows, want the cap 100", len(clamped))
			}
			all := []string{}
			cursor := ""
			for i := 0; i <= completeListRows; i++ {
				ids, n, _, err := list.fetch(&indexerv1.PageRequest{PageSize: 7, Cursor: cursor})
				if err != nil {
					t.Fatal(err)
				}
				all = append(all, ids...)
				if cursor = n; cursor == "" {
					break
				}
			}
			complete, _, _, err := list.fetch(nil)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(all, complete) {
				t.Fatalf("paged walk (%d rows) differs from the complete list (%d rows)", len(all), len(complete))
			}
		})
	}
}

// The other filters keep the default page: an unpaged address or topic list
// returns 25 rows and a cursor.
func TestV1UnpagedUnboundedListsKeepDefaultPage(t *testing.T) {
	h := newTestHarness(t)
	defer h.cleanup()
	ctx := context.Background()
	seedCompleteLists(t, h)
	logs, err := h.client.ListLogs(ctx, &indexerv1.ListLogsRequest{ByAddress: completeAcct})
	if err != nil {
		t.Fatal(err)
	}
	if len(logs.Logs) != 25 || logs.Page.NextCursor == "" || logs.TotalCount != completeListRows {
		t.Fatalf("logs by address: %d rows, next %q, total %d", len(logs.Logs), logs.Page.NextCursor, logs.TotalCount)
	}
	logs, err = h.client.ListLogs(ctx, &indexerv1.ListLogsRequest{Topic0: completeTopic})
	if err != nil {
		t.Fatal(err)
	}
	if len(logs.Logs) != 25 || logs.Page.NextCursor == "" {
		t.Fatalf("logs by topic: %d rows, next %q", len(logs.Logs), logs.Page.NextCursor)
	}
	transfers, err := h.client.ListTokenTransfers(ctx, &indexerv1.ListTokenTransfersRequest{ByToken: completeToken})
	if err != nil {
		t.Fatal(err)
	}
	if len(transfers.Transfers) != 25 || transfers.Page.NextCursor == "" {
		t.Fatalf("transfers by token: %d rows, next %q", len(transfers.Transfers), transfers.Page.NextCursor)
	}
	internals, err := h.client.ListInternalTransactions(ctx, &indexerv1.ListInternalTransactionsRequest{ByAddress: completeAcct})
	if err != nil {
		t.Fatal(err)
	}
	if len(internals.InternalTransactions) != 25 || internals.Page.NextCursor == "" {
		t.Fatalf("internal txs by address: %d rows, next %q", len(internals.InternalTransactions), internals.Page.NextCursor)
	}
	txs, err := h.client.ListTransactions(ctx, &indexerv1.ListTransactionsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(txs.Transactions) != 25 || txs.Page.NextCursor == "" {
		t.Fatalf("transaction feed: %d rows, next %q", len(txs.Transactions), txs.Page.NextCursor)
	}
}

// A complete list below the pruning floor still answers HISTORY_PRUNED.
func TestV1UnpagedBoundedListBelowFloorIsPruned(t *testing.T) {
	h := newTestHarness(t)
	defer h.cleanup()
	ctx := context.Background()
	if _, err := h.pool.Exec(ctx, `INSERT INTO logs(tx_hash,log_index,address,topic0,data,block_number) VALUES($1,0,$2,$3,'0x',1)`, txHash(1), completeAcct, completeTopic); err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Exec(ctx, `INSERT INTO internal_transactions(tx_hash,block_number,trace_address,from_address,to_address,value,call_type) VALUES($1,1,'0',$2,$2,0,'call')`, txHash(1), completeAcct); err != nil {
		t.Fatal(err)
	}
	h.prune(2)
	_, err := h.client.ListLogs(ctx, &indexerv1.ListLogsRequest{ByTxHash: txHash(1)})
	requirePrunedFloor(t, err, "3")
	_, err = h.client.ListTokenTransfers(ctx, &indexerv1.ListTokenTransfersRequest{ByTxHash: txHash(1)})
	requirePrunedFloor(t, err, "3")
	_, err = h.client.ListInternalTransactions(ctx, &indexerv1.ListInternalTransactionsRequest{ByTxHash: txHash(1)})
	requirePrunedFloor(t, err, "3")
	_, err = h.client.ListInternalTransactions(ctx, &indexerv1.ListInternalTransactionsRequest{ByBlock: &indexerv1.ListInternalTransactionsRequest_BlockFilter{Selector: &indexerv1.ListInternalTransactionsRequest_BlockFilter_Number{Number: 1}}})
	requirePrunedFloor(t, err, "3")
	_, err = h.client.ListTransactions(ctx, &indexerv1.ListTransactionsRequest{Filter: &indexerv1.ListTransactionsRequest_ByBlock{ByBlock: &indexerv1.ListTransactionsRequest_BlockFilter{Selector: &indexerv1.ListTransactionsRequest_BlockFilter_Number{Number: 1}}}})
	requirePrunedFloor(t, err, "3")
}

// txChildLists fetches a transaction's logs, token transfers and internal
// calls with the given page, returning each list's rows, total and cursor.
func txChildLists(ctx context.Context, h *testHarness, hash string, page *indexerv1.PageRequest) map[string]func() (int, int64, string, error) {
	return map[string]func() (int, int64, string, error){
		"logs": func() (int, int64, string, error) {
			r, err := h.client.ListLogs(ctx, &indexerv1.ListLogsRequest{ByTxHash: hash, Page: page})
			return len(r.GetLogs()), r.GetTotalCount(), r.GetPage().GetNextCursor(), err
		},
		"token transfers": func() (int, int64, string, error) {
			r, err := h.client.ListTokenTransfers(ctx, &indexerv1.ListTokenTransfersRequest{ByTxHash: hash, Page: page})
			return len(r.GetTransfers()), r.GetTotalCount(), r.GetPage().GetNextCursor(), err
		},
		"internal txs": func() (int, int64, string, error) {
			r, err := h.client.ListInternalTransactions(ctx, &indexerv1.ListInternalTransactionsRequest{ByTxHash: hash, Page: page})
			return len(r.GetInternalTransactions()), r.GetTotalCount(), r.GetPage().GetNextCursor(), err
		},
	}
}

// While history is pruned, a retained transaction's lists are whole: one with
// no rows is an empty list, not HISTORY_PRUNED, and a paged walk ends without
// a terminal continuation. A pruned transaction answers HISTORY_PRUNED, and so
// does an unknown hash, which the indexer cannot tell from a pruned one.
// Paged and unpaged requests answer alike.
func TestV1TxListsWhilePruned(t *testing.T) {
	h := newTestHarness(t)
	defer h.cleanup()
	ctx := context.Background()
	seedCompleteLists(t, h)
	unknown := fmt.Sprintf("0x%064x", 0xdead)
	// Before pruning, an unknown hash is just an empty list.
	for name, fetch := range txChildLists(ctx, h, unknown, nil) {
		if n, total, next, err := fetch(); err != nil || n != 0 || total != 0 || next != "" {
			t.Fatalf("%s of an unknown tx, nothing pruned: %d rows, total %d, next %q, %v", name, n, total, next, err)
		}
	}
	h.prune(2)
	for _, page := range []*indexerv1.PageRequest{nil, {PageSize: 25}} {
		// Transaction 4 is retained (block 4, floor 3) and has no children.
		for name, fetch := range txChildLists(ctx, h, txHash(4), page) {
			if n, total, next, err := fetch(); err != nil || n != 0 || total != 0 || next != "" {
				t.Fatalf("%s of retained tx 4 (page %v): %d rows, total %d, next %q, %v", name, page, n, total, next, err)
			}
		}
		for name, fetch := range txChildLists(ctx, h, txHash(1), page) {
			_, _, _, err := fetch()
			t.Logf("%s of pruned tx 1 (page %v)", name, page)
			requirePrunedFloor(t, err, "3")
		}
		for name, fetch := range txChildLists(ctx, h, unknown, page) {
			_, _, _, err := fetch()
			t.Logf("%s of an unknown tx (page %v)", name, page)
			requirePrunedFloor(t, err, "3")
		}
	}
	// Transaction 5 is retained with 130 children: its last page ends the list.
	for name, fetch := range txChildLists(ctx, h, txHash(5), &indexerv1.PageRequest{PageSize: 100}) {
		n, total, next, err := fetch()
		if err != nil || n != 100 || total != completeListRows || next == "" {
			t.Fatalf("%s first page: %d rows, total %d, next %q, %v", name, n, total, next, err)
		}
		last := txChildLists(ctx, h, txHash(5), &indexerv1.PageRequest{PageSize: 100, Cursor: next})[name]
		if n, _, next, err = last(); err != nil || n != completeListRows-100 || next != "" {
			t.Fatalf("%s last page: %d rows, next %q, %v", name, n, next, err)
		}
	}
}

// A token_address lookup reads that one current balance, zero included.
func TestV1TokenBalanceLookupKeepsZero(t *testing.T) {
	h := newTestHarness(t)
	defer h.cleanup()
	ctx := context.Background()
	seedCompleteLists(t, h)
	zero := fmt.Sprintf("0x%040x", 0x40000)
	r, err := h.client.ListTokenBalances(ctx, &indexerv1.ListTokenBalancesRequest{Address: completeAcct, TokenAddress: zero})
	if err != nil || len(r.Balances) != 1 || r.Balances[0].TokenAddress != zero || r.Balances[0].GetBalance().GetValue() != "0" {
		t.Fatalf("zero-balance lookup: %v %v", r, err)
	}
}

// With history pruned, a retained transaction's or block's complete list is
// still whole and ends without a cursor: no terminal continuation.
func TestV1UnpagedBoundedListsCompleteWhilePruned(t *testing.T) {
	h := newTestHarness(t)
	defer h.cleanup()
	ctx := context.Background()
	seedCompleteLists(t, h)
	h.prune(2)
	for _, list := range completeLists(ctx, h) {
		t.Run(list.name, func(t *testing.T) {
			ids, next, total, err := list.fetch(nil)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(ids, list.want) || next != "" || total != -1 && total != completeListRows {
				t.Fatalf("complete while pruned: %d rows, next %q, total %d", len(ids), next, total)
			}
			paged, next, _, err := list.fetch(&indexerv1.PageRequest{PageSize: 25})
			if err != nil || len(paged) != 25 || next == "" {
				t.Fatalf("paged while pruned: %d rows, next %q, %v", len(paged), next, err)
			}
		})
	}
}

// wideArchiveNode answers every block number with completeListRows
// transactions, so a pruned block's list from the node is longer than a page.
type wideArchiveNode struct{ archiveNode }

func wideNodeTxHash(n uint64, i int) common.Hash {
	return common.BytesToHash(new(big.Int).SetUint64(0x7100_0000 + n*1000 + uint64(i)).Bytes())
}

func (wideArchiveNode) BlockByNumber(_ context.Context, n uint64) (*rpc.RawBlock, error) {
	number := hexutil.Big(*new(big.Int).SetUint64(n))
	to := common.HexToAddress("0xb0b")
	txs := make([]rpc.RawTransaction, completeListRows)
	for i := range txs {
		txs[i] = rpc.RawTransaction{Hash: wideNodeTxHash(n, i), From: common.HexToAddress("0xa11ce"), To: &to}
	}
	return &rpc.RawBlock{Number: &number, Hash: nodeBlockHash(n), Timestamp: hexutil.Uint64(1_700_000_000 + n), Transactions: txs}, nil
}

func (wideArchiveNode) BlockReceipts(_ context.Context, n uint64) ([]*rpclient.Receipt, error) {
	receipts := make([]*rpclient.Receipt, completeListRows)
	for i := range receipts {
		receipts[i] = &rpclient.Receipt{Status: 1, GasUsed: 21_000, TxHash: wideNodeTxHash(n, i)}
	}
	return receipts, nil
}

// A pruned block served from the node is complete when unpaged too, and
// refused the same way over the cap.
func TestV1UnpagedNodeBlockIsComplete(t *testing.T) {
	h := newTestHarness(t)
	defer h.cleanup()
	ctx := context.Background()
	h.prune(2)
	h.srv.cfg.NodeLookup = nodelookup.New(wideArchiveNode{}, nodelookup.Config{})
	block1 := &indexerv1.ListTransactionsRequest_ByBlock{ByBlock: &indexerv1.ListTransactionsRequest_BlockFilter{Selector: &indexerv1.ListTransactionsRequest_BlockFilter_Number{Number: 1}}}
	var md metadata.MD
	list, err := h.client.ListTransactions(ctx, &indexerv1.ListTransactionsRequest{Filter: block1}, grpc.Header(&md))
	if err != nil || servedBy(md) != "node" {
		t.Fatalf("pruned block 1: %v, served by %s", err, servedBy(md))
	}
	if len(list.Transactions) != completeListRows || list.Page.NextCursor != "" {
		t.Fatalf("unpaged node block: %d rows, next %q; want all %d, none", len(list.Transactions), list.Page.NextCursor, completeListRows)
	}
	for i, tx := range list.Transactions {
		if tx.TransactionIndex != uint32(i) || tx.Hash != wideNodeTxHash(1, i).Hex() {
			t.Fatalf("row %d = index %d %s", i, tx.TransactionIndex, tx.Hash)
		}
	}
	paged, err := h.client.ListTransactions(ctx, &indexerv1.ListTransactionsRequest{Filter: block1, Page: &indexerv1.PageRequest{PageSize: 25}})
	if err != nil || len(paged.Transactions) != 25 || paged.Page.NextCursor == "" {
		t.Fatalf("paged node block: %v %v", paged, err)
	}
	h.srv.completeRows = completeListRows - 1
	defer func() { h.srv.completeRows = 0 }()
	txs, err := h.srv.ListTransactions(ctx, &indexerv1.ListTransactionsRequest{Filter: block1})
	requireListTooLarge(t, txs, err)
	h.srv.completeRows, h.srv.completeBytes = 0, proto.Size(list)-1
	defer func() { h.srv.completeBytes = 0 }()
	txs, err = h.srv.ListTransactions(ctx, &indexerv1.ListTransactionsRequest{Filter: block1})
	requireListTooLarge(t, txs, err)
	h.srv.completeBytes = proto.Size(list)
	txs, err = h.srv.ListTransactions(ctx, &indexerv1.ListTransactionsRequest{Filter: block1})
	if err != nil || len(txs.Transactions) != completeListRows {
		t.Fatalf("node block at the size cap: %v", err)
	}
}

// requireTooLargeErr asserts the v2 CHILD_LIST_TOO_LARGE refusal: code
// ResourceExhausted with ErrorInfo reason CHILD_LIST_TOO_LARGE in domain
// indexer.ops, not the work-budget or page-budget ResourceExhausted.
func requireTooLargeErr(t *testing.T, err error) {
	t.Helper()
	requireCode(t, err, codes.ResourceExhausted)
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.Reason == "CHILD_LIST_TOO_LARGE" && info.Domain == "indexer.ops" {
			return
		}
	}
	t.Fatalf("missing CHILD_LIST_TOO_LARGE ErrorInfo: %v", err)
}

// requireListTooLarge asserts the refusal on a direct handler call, and that
// the handler returned no response alongside it.
func requireListTooLarge[T any](t *testing.T, resp *T, err error) {
	t.Helper()
	requireTooLargeErr(t, err)
	if resp != nil {
		t.Fatalf("partial response returned with the error: %v", resp)
	}
}

// unpagedBoundedRequests calls each bounded list's handler directly, unpaged,
// and requires the refusal from every one.
func unpagedBoundedRequests(ctx context.Context, t *testing.T, h *testHarness) {
	t.Helper()
	logs, err := h.srv.ListLogs(ctx, &indexerv1.ListLogsRequest{ByTxHash: txHash(5)})
	requireListTooLarge(t, logs, err)
	transfers, err := h.srv.ListTokenTransfers(ctx, &indexerv1.ListTokenTransfersRequest{ByTxHash: txHash(5)})
	requireListTooLarge(t, transfers, err)
	internals, err := h.srv.ListInternalTransactions(ctx, &indexerv1.ListInternalTransactionsRequest{ByTxHash: txHash(5)})
	requireListTooLarge(t, internals, err)
	internals, err = h.srv.ListInternalTransactions(ctx, &indexerv1.ListInternalTransactionsRequest{ByBlock: &indexerv1.ListInternalTransactionsRequest_BlockFilter{Selector: &indexerv1.ListInternalTransactionsRequest_BlockFilter_Number{Number: 5}}})
	requireListTooLarge(t, internals, err)
	internals, err = h.srv.ListInternalTransactions(ctx, &indexerv1.ListInternalTransactionsRequest{ByBlock: &indexerv1.ListInternalTransactionsRequest_BlockFilter{Selector: &indexerv1.ListInternalTransactionsRequest_BlockFilter_Hash{Hash: fmt.Sprintf("0x%064x", 5)}}})
	requireListTooLarge(t, internals, err)
	txs, err := h.srv.ListTransactions(ctx, &indexerv1.ListTransactionsRequest{Filter: &indexerv1.ListTransactionsRequest_ByBlock{ByBlock: &indexerv1.ListTransactionsRequest_BlockFilter{Selector: &indexerv1.ListTransactionsRequest_BlockFilter_Number{Number: 5}}}})
	requireListTooLarge(t, txs, err)
	txs, err = h.srv.ListTransactions(ctx, &indexerv1.ListTransactionsRequest{Filter: &indexerv1.ListTransactionsRequest_ByBlock{ByBlock: &indexerv1.ListTransactionsRequest_BlockFilter{Selector: &indexerv1.ListTransactionsRequest_BlockFilter_Hash{Hash: fmt.Sprintf("0x%064x", 5)}}}})
	requireListTooLarge(t, txs, err)
	balances, err := h.srv.ListTokenBalances(ctx, &indexerv1.ListTokenBalancesRequest{Address: completeAcct})
	requireListTooLarge(t, balances, err)
}

// Above the row cap an unpaged bounded list fails as a whole, never a
// truncated list. The cap is inclusive and does not apply to paged requests.
func TestV1UnpagedBoundedListOverRowCapFails(t *testing.T) {
	h := newTestHarness(t)
	defer h.cleanup()
	ctx := context.Background()
	seedCompleteLists(t, h)
	for _, list := range completeLists(ctx, h) {
		t.Run(list.name, func(t *testing.T) {
			defer func() { h.srv.completeRows = 0 }()
			h.srv.completeRows = completeListRows - 1
			for _, page := range []*indexerv1.PageRequest{nil, {}} {
				_, _, _, err := list.fetch(page)
				requireTooLargeErr(t, err)
			}
			h.srv.completeRows = completeListRows
			ids, next, _, err := list.fetch(nil)
			if err != nil || len(ids) != completeListRows || next != "" {
				t.Fatalf("at the cap: %d rows, next %q, %v", len(ids), next, err)
			}
			h.srv.completeRows = 1
			ids, next, _, err = list.fetch(&indexerv1.PageRequest{PageSize: 25})
			if err != nil || len(ids) != 25 || next == "" {
				t.Fatalf("paged under a lower cap: %d rows, next %q, %v", len(ids), next, err)
			}
		})
	}
	h.srv.completeRows = completeListRows - 1
	defer func() { h.srv.completeRows = 0 }()
	unpagedBoundedRequests(ctx, t, h)
}

// Above the response-size cap an unpaged bounded list fails the same way.
// The exact cap is the encoded response size, inclusive; the database also
// refuses a list far over it before loading the rows.
func TestV1UnpagedBoundedListOverByteCapFails(t *testing.T) {
	h := newTestHarness(t)
	defer h.cleanup()
	ctx := context.Background()
	seedCompleteLists(t, h)
	defer func() { h.srv.completeBytes = 0 }()

	logsReq := &indexerv1.ListLogsRequest{ByTxHash: txHash(5)}
	txsReq := &indexerv1.ListTransactionsRequest{Filter: &indexerv1.ListTransactionsRequest_ByBlock{ByBlock: &indexerv1.ListTransactionsRequest_BlockFilter{Selector: &indexerv1.ListTransactionsRequest_BlockFilter_Number{Number: 5}}}}
	balancesReq := &indexerv1.ListTokenBalancesRequest{Address: completeAcct}
	logs, err := h.srv.ListLogs(ctx, logsReq)
	if err != nil {
		t.Fatal(err)
	}
	txs, err := h.srv.ListTransactions(ctx, txsReq)
	if err != nil {
		t.Fatal(err)
	}
	balances, err := h.srv.ListTokenBalances(ctx, balancesReq)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		size int
		call func() (int, error)
	}{
		{"logs by tx", proto.Size(logs), func() (int, error) {
			r, err := h.srv.ListLogs(ctx, logsReq)
			if r != nil && err != nil {
				t.Fatal("partial response with the error")
			}
			return len(r.GetLogs()), err
		}},
		{"transactions by block", proto.Size(txs), func() (int, error) {
			r, err := h.srv.ListTransactions(ctx, txsReq)
			if r != nil && err != nil {
				t.Fatal("partial response with the error")
			}
			return len(r.GetTransactions()), err
		}},
		{"token balances", proto.Size(balances), func() (int, error) {
			r, err := h.srv.ListTokenBalances(ctx, balancesReq)
			if r != nil && err != nil {
				t.Fatal("partial response with the error")
			}
			return len(r.GetBalances()), err
		}},
	} {
		h.srv.completeBytes = c.size - 1
		_, err := c.call()
		requireTooLargeErr(t, err)
		h.srv.completeBytes = c.size
		if n, err := c.call(); err != nil || n != completeListRows {
			t.Fatalf("%s at the size cap: %d rows, %v", c.name, n, err)
		}
	}

	h.srv.completeBytes = 1024
	unpagedBoundedRequests(ctx, t, h)
	// The database refuses before loading the rows, without the handler's check.
	if _, err := h.db.V1Logs(ctx, db.V1LogFilter{TxHash: txHash(5)}, db.V1PageInput{Complete: 20000, CompleteBytes: 1024}); !errors.Is(err, db.ErrV1ListTooLarge) {
		t.Fatalf("database size guard: %v", err)
	}
	if _, err := h.db.V1Logs(ctx, db.V1LogFilter{TxHash: txHash(5)}, db.V1PageInput{Complete: completeListRows - 1}); !errors.Is(err, db.ErrV1ListTooLarge) {
		t.Fatalf("database row guard: %v", err)
	}
	// Paged requests are not measured against the complete-list cap.
	paged, err := h.srv.ListLogs(ctx, &indexerv1.ListLogsRequest{ByTxHash: txHash(5), Page: &indexerv1.PageRequest{PageSize: 100}})
	if err != nil || len(paged.Logs) != 100 {
		t.Fatalf("paged under a lower byte cap: %v", err)
	}
}
