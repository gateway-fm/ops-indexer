package grpcserver

// TestReadDiffRun and TestReadDiffCompare check two builds of this server
// against each other (RD-1721): each build answers the same generated corpus
// of V2 reads against the same database, one seeded by internal/db
// TestReadBenchSeed, and the answers are compared in full: rows, page info
// (cursor, end, consistency, anchor) and error code and reason.
//
//	# in each build's tree, against the same database state
//	READ_DIFF_DATABASE_URL=postgres://… READ_DIFF_OUT=base.jsonl \
//	  go test ./internal/grpcserver -run '^TestReadDiffRun$' -count=1
//	READ_DIFF_BASE=base.jsonl READ_DIFF_HEAD=head.jsonl \
//	  go test ./internal/grpcserver -run '^TestReadDiffCompare$' -count=1 -v
//
// READ_DIFF_ONLY runs only the requests whose name contains it (to look into
// one, not to compare). A base answer over its own limits (statement timeout,
// count or HOUR budget) is compared through a base build with those limits
// raised: TestReadDiffCompare writes the names needing it to READ_DIFF_NEED,
// TestReadDiffRun answers only the names listed in READ_DIFF_NAMES, and
// READ_DIFF_BASE_RAISED gives those answers to the comparison, which then
// requires them identical to the head's. Run it on each state the corpus is
// meant to cover: the seeded history, the
// history with its lowest blocks deleted (an index floor above 0) and with
// them pruned (prune_state set). The file is self-contained so it can be
// copied into an older tree to build the base. A difference the corpus
// expects is named by the request's class and checked by rdAllowed; any
// other difference fails the comparison.
import (
	"bufio"
	"bytes"
	"context"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	indexerv2 "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
	"github.com/gateway-fm/chain-indexer/internal/db"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// Allowed difference classes. A request's class names the one difference
// its answer may show between the builds; rdAllowed checks it exactly.
const (
	// The base filtered internal calls' any_party in Go, the head in SQL
	// (accepted): pages are fuller and cursors differ, but the calls read in
	// order are the same, and both builds end the range alike.
	rdInternalAnyParty = "internal any_party in SQL"
	// Fix 3: unfiltered WEEK history counted the days of the first bucket
	// before the start; the head counts from the start's day. Only the first
	// bucket may differ, and only downward.
	rdWeekFromStart = "WEEK from the start's day"
	// Fix 5: a filter no transaction matches (an empty transaction_types,
	// destinations or any_party set). The head answers with nothing at once,
	// ending the range; the base found nothing either, in pages that stop at
	// its scan budget, and ended the range alike (with its limits raised when
	// it ran out of them).
	rdMatchesNothing = "filter matches nothing"
	// Fix 6: unfiltered HOUR history has a 1,500,000-block budget; the base
	// had 250,000. With its budget raised, the base answer is identical.
	rdHourBudget = "HOUR block budget"
)

// rdTimedOut is the one difference any request may show: the base ran out
// of its statement timeout or count budget (DATASET_UNAVAILABLE,
// READ_DEADLINE_EXCEEDED, COUNT_BUDGET_EXCEEDED, READ_BUDGET_EXCEEDED) where
// the head answers, and the base with those limits raised answers exactly as
// the head does. That is the slowness RD-1721 removes.
const rdTimedOut = "base over its limits, identical with them raised"

// rdPageCap bounds the pages read per request; a read stops earlier at the
// end of its range. Internal-call any_party reads, whose pages differ by
// design, read up to rdAllPages pages of 100.
const (
	rdPageCap  = 20
	rdAllPages = 300
)

type rdCase struct {
	name   string
	method string
	req    proto.Message
	pages  int
	class  string
}

type rdRecord struct {
	ID      int      `json:"id"`
	Name    string   `json:"name"`
	Method  string   `json:"method"`
	Class   string   `json:"class,omitempty"`
	Request []byte   `json:"request"`
	Pages   [][]byte `json:"pages"`
	Code    uint32   `json:"code"`
	Reason  string   `json:"reason,omitempty"`
	// Meta is the error's metadata (history_from_block of HISTORY_PRUNED).
	Meta   map[string]string `json:"meta,omitempty"`
	Millis float64           `json:"ms"`
}

var rdService = indexerv2.File_chain_indexer_v2_service_proto.Services().ByName("IndexerService")

func rdOutput(method string) proto.Message {
	md := rdService.Methods().ByName(protoreflect.Name(method))
	mt, err := protoregistry.GlobalTypes.FindMessageByName(md.Output().FullName())
	if err != nil {
		panic(err)
	}
	return mt.New().Interface()
}

func rdInvoke(ctx context.Context, conn *grpc.ClientConn, method string, req proto.Message) (proto.Message, error) {
	resp := rdOutput(method)
	err := conn.Invoke(ctx, "/"+string(rdService.FullName())+"/"+method, req, resp)
	return resp, err
}

// rdPage returns a response's page info, nil for one without.
func rdPage(m proto.Message) *indexerv2.PageInfo {
	r := m.ProtoReflect()
	f := r.Descriptor().Fields().ByName("page")
	if f == nil || !r.Has(f) {
		return nil
	}
	p, _ := r.Get(f).Message().Interface().(*indexerv2.PageInfo)
	return p
}

// rdNext is req for the page after resp, as a client asks for it: the
// cursor, read at the first page's anchor, epoch and run floor. Nil when
// resp ends the read or req takes no cursor.
func rdNext(req, resp proto.Message) proto.Message {
	info := rdPage(resp)
	if info == nil || info.GetNextStartAfter() == nil {
		return nil
	}
	next := proto.Clone(req)
	r := next.ProtoReflect()
	pf, rf := r.Descriptor().Fields().ByName("page"), r.Descriptor().Fields().ByName("read")
	if pf == nil || rf == nil {
		return nil
	}
	page := &indexerv2.PageRequest{}
	if r.Has(pf) {
		page = proto.Clone(r.Get(pf).Message().Interface()).(*indexerv2.PageRequest)
	}
	page.StartAfter = info.NextStartAfter
	r.Set(pf, protoreflect.ValueOfMessage(page.ProtoReflect()))
	floor := info.RunFloorBlock
	read := &indexerv2.ReadContext{ReadAt: info.ReadAt, ExpectDatasetEpoch: info.DatasetEpoch, ExpectedRunFloor: &floor}
	r.Set(rf, protoreflect.ValueOfMessage(read.ProtoReflect()))
	return next
}

func rdReason(err error) (string, map[string]string) {
	for _, d := range status.Convert(err).Details() {
		if i, ok := d.(*errdetails.ErrorInfo); ok {
			return i.GetReason(), i.GetMetadata()
		}
	}
	return "", nil
}

func TestReadDiffRun(t *testing.T) {
	dsn, out := os.Getenv("READ_DIFF_DATABASE_URL"), os.Getenv("READ_DIFF_OUT")
	if dsn == "" || out == "" {
		t.Skip("READ_DIFF_DATABASE_URL or READ_DIFF_OUT is not set")
	}
	ctx := context.Background()
	database, err := db.New(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	_ = probe.Close()
	srv, err := New(Config{ListenAddr: addr, OPStackEnabled: true, DatasetReady: func() bool { return true }}, database)
	if err != nil {
		t.Fatal(err)
	}
	serveCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() { _ = srv.Serve(serveCtx) }()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(16<<20), grpc.WaitForReady(true)))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cases := rdCorpus(t, ctx, indexerv2.NewIndexerServiceClient(conn))
	if path := os.Getenv("READ_DIFF_NAMES"); path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		names := map[string]bool{}
		for _, n := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
			names[n] = n != ""
		}
		var some []rdCase
		for _, c := range cases {
			if names[c.name] {
				some = append(some, c)
			}
		}
		cases = some
	}
	if only := os.Getenv("READ_DIFF_ONLY"); only != "" {
		var some []rdCase
		for _, c := range cases {
			if strings.Contains(c.name, only) {
				some = append(some, c)
			}
		}
		cases = some
	}
	f, err := os.Create(out)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	enc := json.NewEncoder(w)
	det := proto.MarshalOptions{Deterministic: true}
	for i, c := range cases {
		rec := rdRecord{ID: i, Name: c.name, Method: c.method, Class: c.class}
		if rec.Request, err = det.Marshal(c.req); err != nil {
			t.Fatal(err)
		}
		req := c.req
		start := time.Now()
		for p := 0; p < max(c.pages, 1) && req != nil; p++ {
			resp, err := rdInvoke(ctx, conn, c.method, req)
			if err != nil {
				rec.Code = uint32(status.Code(err))
				rec.Reason, rec.Meta = rdReason(err)
				break
			}
			b, err := det.Marshal(resp)
			if err != nil {
				t.Fatal(err)
			}
			rec.Pages = append(rec.Pages, b)
			req = rdNext(req, resp)
		}
		rec.Millis = float64(time.Since(start).Microseconds()) / 1000
		if err := enc.Encode(rec); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d requests answered into %s", len(cases), out)
}

// Fixture layout of internal/db TestReadBenchSeed: transaction i is in block
// i/3+1 at index i%3; 0x…07 sends 2% of them; contracts 0xcc…0-4 receive the
// token transfers (every 25th transaction, i%25 == 3), each with one Transfer
// log; internal calls go to contracts 0xcc…0-49.
func rdEOA(j int64) []byte { return rdHex(fmt.Sprintf("%040x", j)) }
func rdContract(c int64) []byte {
	return rdHex(fmt.Sprintf("cc%038x", c))
}
func rdTx(i int64) []byte {
	a := md5.Sum([]byte(fmt.Sprintf("t%d", i)))
	b := md5.Sum([]byte(fmt.Sprintf("u%d", i)))
	return append(a[:], b[:]...)
}
func rdHex(s string) []byte {
	b := make([]byte, len(s)/2)
	for i := range b {
		fmt.Sscanf(s[2*i:2*i+2], "%02x", &b[i])
	}
	return b
}
func rdTopic(a []byte) []byte { return append(make([]byte, 12), a...) }
func rdMissing(n byte) []byte { b := make([]byte, 32); b[0], b[31] = 0xee, n; return b }

func rdCorpus(t *testing.T, ctx context.Context, client indexerv2.IndexerServiceClient) []rdCase {
	view, err := client.GetChainView(ctx, &indexerv2.GetChainViewRequest{})
	if err != nil {
		t.Fatal(err)
	}
	head := view.GetSafeHead().GetBlockNumber()
	headTS := view.GetSafeHeadTimestamp()
	floor := max(view.GetPage().GetHistoryFromBlock(), view.GetPage().GetRunFloorBlock(), view.GetLowestIndexed())
	mid := floor + (head-floor)/2
	quarter := floor + (head-floor)/4
	t.Logf("head %d, floor %d, history from %d, run floor %d", head, floor, view.GetPage().GetHistoryFromBlock(), view.GetPage().GetRunFloorBlock())
	u := func(v uint64) *uint64 { return &v }
	txAt := func(block uint64, k int64) int64 { return int64(block-1)*3 + k }
	readAt := func(n uint64) *indexerv2.ReadContext {
		r, e := client.ListBlocks(ctx, &indexerv2.ListBlocksRequest{BlockRange: &indexerv2.BlockRange{FromBlock: u(n), ToBlock: u(n)}})
		if e != nil || len(r.GetBlocks()) != 1 {
			t.Fatalf("block %d: %v", n, e)
		}
		return &indexerv2.ReadContext{ReadAt: &indexerv2.ReadAt{BlockNumber: n, BlockHash: r.GetBlocks()[0].GetHash()}}
	}
	pinned := readAt(head)
	pinned.ExpectDatasetEpoch = view.GetPage().GetDatasetEpoch()
	pinned.ExpectedRunFloor = u(floor + 1000)
	reads := []struct {
		name string
		rc   *indexerv2.ReadContext
	}{{"head", nil}, {"behind 7", readAt(head - 7)}, {"behind 40000", readAt(head - 40000)}, {"pinned floor+1000", pinned}}
	ranges := []struct {
		name string
		r    *indexerv2.BlockRange
	}{
		{"no range", nil},
		{"recent", &indexerv2.BlockRange{FromBlock: u(head - 100)}},
		{"past 1000", &indexerv2.BlockRange{FromBlock: u(mid), ToBlock: u(mid + 999)}},
		{"past wide", &indexerv2.BlockRange{FromBlock: u(quarter), ToBlock: u(head - 40000)}},
		{"to only", &indexerv2.BlockRange{ToBlock: u(mid)}},
		{"one block", &indexerv2.BlockRange{FromBlock: u(mid + 7), ToBlock: u(mid + 7)}},
		{"from floor", &indexerv2.BlockRange{FromBlock: u(floor), ToBlock: u(mid)}},
	}
	if floor >= 50 {
		ranges = append(ranges, struct {
			name string
			r    *indexerv2.BlockRange
		}{"across floor", &indexerv2.BlockRange{FromBlock: u(floor - 50), ToBlock: u(floor + 500)}})
	}
	orders := []indexerv2.Order{indexerv2.Order_ORDER_DESCENDING, indexerv2.Order_ORDER_ASCENDING}
	set := func(addrs ...[]byte) *indexerv2.AddressSet {
		s := &indexerv2.AddressSet{Addresses: addrs}
		sort.Slice(s.Addresses, func(i, j int) bool { return bytes.Compare(s.Addresses[i], s.Addresses[j]) < 0 })
		return s
	}
	eoas := func(n int) *indexerv2.AddressSet {
		var a [][]byte
		for j := 0; j < n; j++ {
			a = append(a, rdEOA(int64(j*7+100)))
		}
		return set(a...)
	}
	hashes := func(n int, missing int) *indexerv2.HashSet {
		s := &indexerv2.HashSet{}
		span := int64(head-floor) * 3
		for j := int64(0); j < int64(n); j++ {
			s.Hashes = append(s.Hashes, rdTx(int64(floor)*3+j*span/int64(n)))
		}
		for j := 0; j < missing; j++ {
			s.Hashes = append(s.Hashes, rdMissing(byte(j)))
		}
		sort.Slice(s.Hashes, func(i, j int) bool { return bytes.Compare(s.Hashes[i], s.Hashes[j]) < 0 })
		return s
	}
	// Transfer transactions (i%25 == 3), spread over the retained history.
	transferHashes := func(n int) *indexerv2.HashSet {
		s := &indexerv2.HashSet{}
		span := int64(head-floor) * 3
		for j := int64(0); j < int64(n); j++ {
			i := (int64(floor)*3+j*span/int64(n))/25*25 + 3
			s.Hashes = append(s.Hashes, rdTx(i))
		}
		sort.Slice(s.Hashes, func(i, j int) bool { return bytes.Compare(s.Hashes[i], s.Hashes[j]) < 0 })
		return s
	}
	hot, sparse := rdEOA(7), rdEOA(12345)
	midTransfer := txAt(mid, 0)/25*25 + 3
	var cases []rdCase
	add := func(name, method string, req proto.Message, pages int, class string) {
		cases = append(cases, rdCase{name: name, method: method, req: req, pages: pages, class: class})
	}

	// Blocks.
	for _, rd := range reads {
		for _, r := range ranges {
			for _, o := range orders {
				add(fmt.Sprintf("blocks %s %s %v", rd.name, r.name, o), "ListBlocks",
					&indexerv2.ListBlocksRequest{Read: rd.rc, BlockRange: r.r, Page: &indexerv2.PageRequest{Order: o}}, rdPageCap, "")
			}
		}
	}

	// Transactions.
	txFilters := []struct {
		name  string
		f     *indexerv2.TransactionFilter
		class string
	}{
		{"none", &indexerv2.TransactionFilter{}, ""},
		{"any_party hot", &indexerv2.TransactionFilter{AnyParty: set(hot)}, ""},
		{"any_party sparse", &indexerv2.TransactionFilter{AnyParty: set(sparse)}, ""},
		{"any_party 3", &indexerv2.TransactionFilter{AnyParty: eoas(3)}, ""},
		{"any_party 40", &indexerv2.TransactionFilter{AnyParty: eoas(40)}, ""},
		{"any_party contract", &indexerv2.TransactionFilter{AnyParty: set(rdContract(3))}, ""},
		{"any_party empty", &indexerv2.TransactionFilter{AnyParty: &indexerv2.AddressSet{}}, rdMatchesNothing},
		{"from hot", &indexerv2.TransactionFilter{From: set(hot)}, ""},
		{"to contract", &indexerv2.TransactionFilter{To: set(rdContract(3))}, ""},
		{"from hot to contract", &indexerv2.TransactionFilter{From: set(hot), To: set(rdContract(1))}, ""},
		{"match_any from 10", &indexerv2.TransactionFilter{MatchAny: &indexerv2.TransactionMatchAny{From: eoas(10)}}, ""},
		{"match_any 100 and hashes", &indexerv2.TransactionFilter{MatchAny: &indexerv2.TransactionMatchAny{From: eoas(100), To: eoas(100), TransactionHashes: hashes(5, 1)}}, ""},
		{"match_any to contracts", &indexerv2.TransactionFilter{MatchAny: &indexerv2.TransactionMatchAny{To: set(rdContract(0), rdContract(1), rdContract(2), rdContract(3), rdContract(4))}}, ""},
		{"match_any empty", &indexerv2.TransactionFilter{MatchAny: &indexerv2.TransactionMatchAny{}}, ""},
		{"transaction_hash mid", &indexerv2.TransactionFilter{TransactionHash: rdTx(txAt(mid, 1))}, ""},
		{"transaction_hash missing", &indexerv2.TransactionFilter{TransactionHash: rdMissing(9)}, ""},
		{"transaction_hashes 5", &indexerv2.TransactionFilter{TransactionHashes: hashes(5, 1)}, ""},
		{"transaction_hashes 100", &indexerv2.TransactionFilter{TransactionHashes: hashes(100, 2)}, ""},
		{"transaction_hashes missing", &indexerv2.TransactionFilter{TransactionHashes: hashes(0, 3)}, ""},
		{"types 2", &indexerv2.TransactionFilter{TransactionTypes: &indexerv2.TransactionTypeSet{Types: []uint32{2}}}, ""},
		{"types 0", &indexerv2.TransactionFilter{TransactionTypes: &indexerv2.TransactionTypeSet{Types: []uint32{0}}}, ""},
		{"types empty", &indexerv2.TransactionFilter{TransactionTypes: &indexerv2.TransactionTypeSet{}}, rdMatchesNothing},
		{"destinations empty", &indexerv2.TransactionFilter{Destinations: &indexerv2.DestinationPredicates{}}, rdMatchesNothing},
		{"destinations interval", &indexerv2.TransactionFilter{Destinations: &indexerv2.DestinationPredicates{Intervals: []*indexerv2.DestinationInterval{{
			ToAddress: rdContract(3), From: &indexerv2.TransactionPosition{BlockNumber: mid}, To: &indexerv2.TransactionPosition{BlockNumber: mid + 3000}}}}}, ""},
		{"last hour", &indexerv2.TransactionFilter{TimeRange: &indexerv2.TimeRange{FromTimestamp: u(headTS - 3600)}}, ""},
		{"hot types 2", &indexerv2.TransactionFilter{AnyParty: set(hot), TransactionTypes: &indexerv2.TransactionTypeSet{Types: []uint32{2}}}, ""},
	}
	// A filter only Go decides, matching nothing or almost nothing, reads
	// every row of its range: those take the narrow ranges, which still end
	// at the head, inside the history and across its floor.
	narrow := map[string]bool{"recent": true, "past 1000": true, "one block": true, "across floor": true}
	scansAll := func(name string) bool {
		return name == "types 0" || name == "types empty" || name == "destinations empty" || name == "any_party empty" || name == "destinations interval"
	}
	withRange := func(f *indexerv2.TransactionFilter, r *indexerv2.BlockRange) *indexerv2.TransactionFilter {
		c := proto.Clone(f).(*indexerv2.TransactionFilter)
		c.BlockRange = r
		return c
	}
	for _, tf := range txFilters {
		for _, r := range ranges {
			if scansAll(tf.name) && !narrow[r.name] {
				continue
			}
			for _, o := range orders {
				add(fmt.Sprintf("transactions %s %s %v", tf.name, r.name, o), "ListTransactions",
					&indexerv2.ListTransactionsRequest{Filter: withRange(tf.f, r.r), Page: &indexerv2.PageRequest{Order: o}}, rdPageCap, tf.class)
			}
			for _, rd := range []int{0, 2} {
				add(fmt.Sprintf("count transactions %s %s %s", tf.name, r.name, reads[rd].name), "CountTransactions",
					&indexerv2.CountTransactionsRequest{Read: reads[rd].rc, Filter: withRange(tf.f, r.r)}, 1, tf.class)
			}
		}
		for _, rd := range reads[1:] {
			if scansAll(tf.name) {
				continue
			}
			add(fmt.Sprintf("transactions %s %s", tf.name, rd.name), "ListTransactions",
				&indexerv2.ListTransactionsRequest{Read: rd.rc, Filter: tf.f}, rdPageCap, tf.class)
		}
	}
	for _, size := range []int32{1, 100} {
		for _, tf := range txFilters[:2] {
			for _, o := range orders {
				add(fmt.Sprintf("transactions %s page %d %v", tf.name, size, o), "ListTransactions",
					&indexerv2.ListTransactionsRequest{Filter: tf.f, Page: &indexerv2.PageRequest{PageSize: size, Order: o}}, rdPageCap, tf.class)
			}
		}
	}

	// A read_at 40,000 blocks behind the head, as every later page of a paged
	// read gets, with each range and order.
	behind := reads[2]
	pastTx := map[string]bool{"none": true, "any_party hot": true, "any_party 3": true, "any_party contract": true, "from hot": true,
		"match_any from 10": true, "transaction_hashes 100": true, "types 2": true, "last hour": true}
	for _, tf := range txFilters {
		if !pastTx[tf.name] {
			continue
		}
		for _, r := range ranges {
			for _, o := range orders {
				add(fmt.Sprintf("transactions %s %s %v %s", tf.name, r.name, o, behind.name), "ListTransactions",
					&indexerv2.ListTransactionsRequest{Read: behind.rc, Filter: withRange(tf.f, r.r), Page: &indexerv2.PageRequest{Order: o}}, rdPageCap, tf.class)
			}
		}
	}

	// Logs.
	transfer := rdHex("ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef")
	anyHot := &indexerv2.HashSet{Hashes: [][]byte{rdTopic(hot)}}
	logFilters := []struct {
		name string
		f    *indexerv2.LogFilter
	}{
		{"none", &indexerv2.LogFilter{}},
		{"address", &indexerv2.LogFilter{Addresses: set(rdContract(1))}},
		{"topic0", &indexerv2.LogFilter{Topic0: &indexerv2.HashSet{Hashes: [][]byte{transfer}}}},
		{"topic1 hot", &indexerv2.LogFilter{Topic1: anyHot}},
		{"address topic1 hot", &indexerv2.LogFilter{Addresses: set(rdContract(1)), Topic1: anyHot}},
		{"transaction_hash", &indexerv2.LogFilter{TransactionHash: rdTx(midTransfer)}},
		{"transaction_hash missing", &indexerv2.LogFilter{TransactionHash: rdMissing(1)}},
		{"transaction_hashes 10", &indexerv2.LogFilter{TransactionHashes: transferHashes(10)}},
		{"transaction_hashes 100", &indexerv2.LogFilter{TransactionHashes: transferHashes(100)}},
		{"transaction_hashes missing", &indexerv2.LogFilter{TransactionHashes: hashes(0, 2)}},
		{"transaction_hashes empty", &indexerv2.LogFilter{TransactionHashes: &indexerv2.HashSet{}}},
		{"any_indexed_topic transaction_hashes 100", &indexerv2.LogFilter{AnyIndexedTopic: anyHot, TransactionHashes: transferHashes(100)}},
		{"any_indexed_topic transaction_hash", &indexerv2.LogFilter{AnyIndexedTopic: anyHot, TransactionHash: rdTx(midTransfer)}},
		{"any_indexed_topic transaction_hash missing", &indexerv2.LogFilter{AnyIndexedTopic: anyHot, TransactionHash: rdMissing(2)}},
		{"any_indexed_topic block_number", &indexerv2.LogFilter{AnyIndexedTopic: anyHot, BlockNumber: u(uint64(midTransfer/3) + 1)}},
		{"any_indexed_topic", &indexerv2.LogFilter{AnyIndexedTopic: anyHot}},
		{"block_number", &indexerv2.LogFilter{BlockNumber: u(uint64(midTransfer/3) + 1)}},
	}
	for _, lf := range logFilters {
		for _, r := range ranges {
			f := proto.Clone(lf.f).(*indexerv2.LogFilter)
			f.BlockRange = r.r
			for _, o := range orders {
				add(fmt.Sprintf("logs %s %s %v", lf.name, r.name, o), "ListLogs", &indexerv2.ListLogsRequest{Filter: f, Page: &indexerv2.PageRequest{Order: o}}, rdPageCap, "")
			}
			add(fmt.Sprintf("count logs %s %s", lf.name, r.name), "CountLogs", &indexerv2.CountLogsRequest{Filter: f}, 1, "")
		}
		add(fmt.Sprintf("logs %s behind 40000", lf.name), "ListLogs", &indexerv2.ListLogsRequest{Read: reads[2].rc, Filter: lf.f}, rdPageCap, "")
		if lf.name == "none" || lf.name == "address" || lf.name == "topic1 hot" || lf.name == "transaction_hashes 100" || lf.name == "any_indexed_topic" || lf.name == "block_number" {
			for _, r := range ranges {
				f := proto.Clone(lf.f).(*indexerv2.LogFilter)
				f.BlockRange = r.r
				for _, o := range orders {
					add(fmt.Sprintf("logs %s %s %v %s", lf.name, r.name, o, behind.name), "ListLogs", &indexerv2.ListLogsRequest{Read: behind.rc, Filter: f, Page: &indexerv2.PageRequest{Order: o}}, rdPageCap, "")
				}
			}
		}
	}

	// Token transfers.
	kind := indexerv2.TokenKind_TOKEN_KIND_ERC20
	transferFilters := []struct {
		name string
		f    *indexerv2.TransferFilter
	}{
		{"none", &indexerv2.TransferFilter{}},
		{"any_party hot", &indexerv2.TransferFilter{AnyParty: set(hot)}},
		{"any_party sparse", &indexerv2.TransferFilter{AnyParty: set(sparse)}},
		{"any_party 3", &indexerv2.TransferFilter{AnyParty: eoas(3)}},
		{"any_party 40", &indexerv2.TransferFilter{AnyParty: eoas(40)}},
		{"any_party empty", &indexerv2.TransferFilter{AnyParty: &indexerv2.AddressSet{}}},
		{"tokens", &indexerv2.TransferFilter{Tokens: set(rdContract(1))}},
		{"from hot", &indexerv2.TransferFilter{From: set(hot)}},
		{"transaction_hash", &indexerv2.TransferFilter{TransactionHash: rdTx(midTransfer)}},
		{"transaction_hash missing", &indexerv2.TransferFilter{TransactionHash: rdMissing(3)}},
		{"block_number", &indexerv2.TransferFilter{BlockNumber: u(uint64(midTransfer/3) + 1)}},
		{"erc20 hot", &indexerv2.TransferFilter{TokenKind: &kind, AnyParty: set(hot)}},
	}
	for _, tf := range transferFilters {
		for _, r := range ranges {
			f := proto.Clone(tf.f).(*indexerv2.TransferFilter)
			f.BlockRange = r.r
			for _, o := range orders {
				add(fmt.Sprintf("transfers %s %s %v", tf.name, r.name, o), "ListTokenTransfers", &indexerv2.ListTokenTransfersRequest{Filter: f, Page: &indexerv2.PageRequest{Order: o}}, rdPageCap, "")
			}
			add(fmt.Sprintf("count transfers %s %s", tf.name, r.name), "CountTokenTransfers", &indexerv2.CountTokenTransfersRequest{Filter: f}, 1, "")
		}
		add(fmt.Sprintf("transfers %s behind 40000", tf.name), "ListTokenTransfers", &indexerv2.ListTokenTransfersRequest{Read: reads[2].rc, Filter: tf.f}, rdPageCap, "")
		if tf.name == "none" || tf.name == "any_party hot" || tf.name == "any_party 3" || tf.name == "tokens" {
			for _, r := range ranges {
				f := proto.Clone(tf.f).(*indexerv2.TransferFilter)
				f.BlockRange = r.r
				for _, o := range orders {
					add(fmt.Sprintf("transfers %s %s %v %s", tf.name, r.name, o, behind.name), "ListTokenTransfers", &indexerv2.ListTokenTransfersRequest{Read: behind.rc, Filter: f, Page: &indexerv2.PageRequest{Order: o}}, rdPageCap, "")
				}
			}
		}
	}

	// Internal calls. any_party is the accepted difference: read 30 pages of
	// 100 and compare the calls in order.
	internals, err := client.ListInternalTransactions(ctx, &indexerv2.ListInternalTransactionsRequest{Filter: &indexerv2.InternalFilter{BlockRange: &indexerv2.BlockRange{FromBlock: u(mid), ToBlock: u(mid + 20)}}})
	if err != nil || len(internals.GetInternalTransactions()) == 0 {
		t.Fatalf("internal calls near block %d: %v", mid, err)
	}
	call := internals.GetInternalTransactions()[0]
	internalFilters := []struct {
		name  string
		f     *indexerv2.InternalFilter
		class string
	}{
		{"none", &indexerv2.InternalFilter{}, ""},
		{"any_party contract", &indexerv2.InternalFilter{AnyParty: set(rdContract(7))}, rdInternalAnyParty},
		{"any_party caller", &indexerv2.InternalFilter{AnyParty: set(call.GetFrom())}, rdInternalAnyParty},
		{"any_party 3", &indexerv2.InternalFilter{AnyParty: set(call.GetFrom(), rdEOA(101), rdContract(9))}, rdInternalAnyParty},
		{"any_party empty", &indexerv2.InternalFilter{AnyParty: &indexerv2.AddressSet{}}, rdInternalAnyParty},
		{"transaction_hash", &indexerv2.InternalFilter{TransactionHash: call.GetKey().GetTransactionHash()}, ""},
		{"transaction_hash missing", &indexerv2.InternalFilter{TransactionHash: rdMissing(4)}, ""},
		{"block_number", &indexerv2.InternalFilter{BlockNumber: u(call.GetKey().GetBlockNumber())}, ""},
	}
	for _, it := range internalFilters {
		pages, size := rdPageCap, int32(0)
		if it.class != "" {
			pages, size = rdAllPages, 100
		}
		for _, r := range ranges {
			f := proto.Clone(it.f).(*indexerv2.InternalFilter)
			f.BlockRange = r.r
			for _, o := range orders {
				for _, rd := range []struct {
					name string
					rc   *indexerv2.ReadContext
				}{{"", nil}, {" " + behind.name, behind.rc}} {
					add(fmt.Sprintf("internals %s %s %v%s", it.name, r.name, o, rd.name), "ListInternalTransactions",
						&indexerv2.ListInternalTransactionsRequest{Read: rd.rc, Filter: f, Page: &indexerv2.PageRequest{Order: o, PageSize: size}}, pages, it.class)
				}
			}
		}
	}

	// Points and batches.
	for _, rd := range reads[:3] {
		for _, h := range []struct {
			name string
			hash []byte
		}{{"old", rdTx(txAt(floor+10, 2))}, {"mid", rdTx(txAt(mid, 1))}, {"recent", rdTx(txAt(head-3, 0))}, {"missing", rdMissing(5)}, {"below floor", rdTx(txAt(max(floor, 20)-10, 0))}} {
			add(fmt.Sprintf("transaction %s %s", h.name, rd.name), "GetTransaction", &indexerv2.GetTransactionRequest{Read: rd.rc, Hash: h.hash}, 1, "")
		}
		for _, b := range []struct {
			name   string
			hashes [][]byte
		}{
			{"5", hashes(5, 0).Hashes},
			{"5 and missing", hashes(5, 1).Hashes},
			{"spread 25", hashes(25, 0).Hashes},
			{"with recent", append(hashes(4, 0).Hashes, rdTx(txAt(head-3, 1)))},
		} {
			add(fmt.Sprintf("batch %s %s", b.name, rd.name), "BatchGetTransactions", &indexerv2.BatchGetTransactionsRequest{Read: rd.rc, Hashes: b.hashes}, 1, "")
		}
	}

	// History.
	day := uint64(86400)
	window := func(from, to uint64) *indexerv2.TimeRange {
		return &indexerv2.TimeRange{FromTimestamp: u(from), ToTimestamp: u(to)}
	}
	today := headTS - headTS%day
	// A start at 23:00 on a day that is not a Monday.
	midweek := today - 3*day + 23*3600
	if (midweek/day+3)%7 == 0 {
		midweek -= day
	}
	monday := today - ((today/day+3)%7)*day
	history := []struct {
		name   string
		bucket indexerv2.TimeBucket
		tr     *indexerv2.TimeRange
		f      *indexerv2.TransactionFilter
		class  string
	}{
		{"day 30d", indexerv2.TimeBucket_TIME_BUCKET_DAY, window(today-30*day, headTS), nil, ""},
		{"day from midday", indexerv2.TimeBucket_TIME_BUCKET_DAY, window(today-5*day+12*3600, headTS), nil, ""},
		{"week from midweek", indexerv2.TimeBucket_TIME_BUCKET_WEEK, window(midweek, headTS), nil, rdWeekFromStart},
		{"week from monday", indexerv2.TimeBucket_TIME_BUCKET_WEEK, window(monday-7*day, headTS), nil, ""},
		{"hour 24h", indexerv2.TimeBucket_TIME_BUCKET_HOUR, window(headTS-86400, headTS), nil, ""},
		{"hour 168h", indexerv2.TimeBucket_TIME_BUCKET_HOUR, window(headTS-7*86400, headTS), nil, rdHourBudget},
		{"hour 3d ago", indexerv2.TimeBucket_TIME_BUCKET_HOUR, window(headTS-3*86400, headTS-2*86400), nil, ""},
		{"hour 24h match_any hot", indexerv2.TimeBucket_TIME_BUCKET_HOUR, window(headTS-86400, headTS), &indexerv2.TransactionFilter{MatchAny: &indexerv2.TransactionMatchAny{From: set(hot)}}, ""},
		{"day 3d from hot", indexerv2.TimeBucket_TIME_BUCKET_DAY, window(today-3*day, headTS), &indexerv2.TransactionFilter{From: set(hot)}, ""},
		{"day 2d any_party hot", indexerv2.TimeBucket_TIME_BUCKET_DAY, window(today-2*day, headTS), &indexerv2.TransactionFilter{AnyParty: set(hot)}, ""},
		{"day old any_party hot", indexerv2.TimeBucket_TIME_BUCKET_DAY, window(today-6*day, today-5*day-1), &indexerv2.TransactionFilter{AnyParty: set(hot)}, ""},
		{"day 7d types 2", indexerv2.TimeBucket_TIME_BUCKET_DAY, window(today-7*day, headTS), &indexerv2.TransactionFilter{TransactionTypes: &indexerv2.TransactionTypeSet{Types: []uint32{2}}}, ""},
		{"day 7d types empty", indexerv2.TimeBucket_TIME_BUCKET_DAY, window(today-7*day, headTS), &indexerv2.TransactionFilter{TransactionTypes: &indexerv2.TransactionTypeSet{}}, rdMatchesNothing},
		{"day 7d any_party empty", indexerv2.TimeBucket_TIME_BUCKET_DAY, window(today-7*day, headTS), &indexerv2.TransactionFilter{AnyParty: &indexerv2.AddressSet{}}, rdMatchesNothing},
		{"week from midweek from hot", indexerv2.TimeBucket_TIME_BUCKET_WEEK, window(midweek, headTS), &indexerv2.TransactionFilter{From: set(hot)}, ""},
	}
	for _, h := range history {
		for _, rd := range reads[:3] {
			add(fmt.Sprintf("history %s %s", h.name, rd.name), "GetTransactionHistory",
				&indexerv2.GetTransactionHistoryRequest{Read: rd.rc, Bucket: h.bucket, TimeRange: h.tr, Filter: h.f}, 1, h.class)
		}
	}

	// Creations, first activity and counterparties.
	verified := true
	for _, r := range ranges {
		for _, o := range orders {
			for _, rd := range []struct {
				name string
				rc   *indexerv2.ReadContext
			}{{"", nil}, {" " + behind.name, behind.rc}} {
				add(fmt.Sprintf("contracts %s %v%s", r.name, o, rd.name), "ListContracts", &indexerv2.ListContractsRequest{Read: rd.rc, BlockRange: r.r, Page: &indexerv2.PageRequest{Order: o}}, rdPageCap, "")
				add(fmt.Sprintf("tokens %s %v%s", r.name, o, rd.name), "ListTokens", &indexerv2.ListTokensRequest{Read: rd.rc, BlockRange: r.r, Page: &indexerv2.PageRequest{Order: o}}, rdPageCap, "")
			}
			add(fmt.Sprintf("contracts %s %v verified", r.name, o), "ListContracts", &indexerv2.ListContractsRequest{BlockRange: r.r, Verified: &verified, Page: &indexerv2.PageRequest{Order: o, PageSize: 5}}, rdPageCap, "")
		}
		for _, f := range []struct {
			name  string
			f     *indexerv2.TransactionFilter
			class string
		}{{"", nil, ""}, {" types empty", &indexerv2.TransactionFilter{TransactionTypes: &indexerv2.TransactionTypeSet{}}, rdMatchesNothing}} {
			tf := withRange(&indexerv2.TransactionFilter{}, r.r)
			if f.f != nil {
				tf = withRange(f.f, r.r)
			}
			add(fmt.Sprintf("first activity%s %s", f.name, r.name), "BatchFirstActivity",
				&indexerv2.BatchFirstActivityRequest{Targets: set(hot, sparse, rdContract(3)), Filter: tf}, 1, f.class)
			add(fmt.Sprintf("first activity%s %s %s", f.name, r.name, behind.name), "BatchFirstActivity",
				&indexerv2.BatchFirstActivityRequest{Read: behind.rc, Targets: set(hot, sparse, rdContract(3)), Filter: tf}, 1, f.class)
		}
		add(fmt.Sprintf("counterparties %s", r.name), "ListCounterparties", &indexerv2.ListCounterpartiesRequest{Targets: set(sparse), BlockRange: r.r}, 1, "")
		add(fmt.Sprintf("counterparties %s %s", r.name, behind.name), "ListCounterparties", &indexerv2.ListCounterpartiesRequest{Read: behind.rc, Targets: set(sparse), BlockRange: r.r}, 1, "")
	}
	// Reads pinned to a run floor above the index's.
	add("transactions pinned floor", "ListTransactions", &indexerv2.ListTransactionsRequest{Read: pinned}, rdPageCap, "")
	add("count transactions pinned floor", "CountTransactions", &indexerv2.CountTransactionsRequest{Read: pinned, Filter: &indexerv2.TransactionFilter{BlockRange: &indexerv2.BlockRange{FromBlock: u(floor)}}}, 1, "")
	add("logs pinned floor asc", "ListLogs", &indexerv2.ListLogsRequest{Read: pinned, Page: &indexerv2.PageRequest{Order: indexerv2.Order_ORDER_ASCENDING}}, rdPageCap, "")
	return cases
}

func rdLoad(t *testing.T, path string) []rdRecord {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []rdRecord
	dec := json.NewDecoder(f)
	for dec.More() {
		var r rdRecord
		if err := dec.Decode(&r); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func rdPages(t *testing.T, r rdRecord) []proto.Message {
	t.Helper()
	var out []proto.Message
	for _, b := range r.Pages {
		m := rdOutput(r.Method)
		if err := proto.Unmarshal(b, m); err != nil {
			t.Fatal(err)
		}
		out = append(out, m)
	}
	return out
}

func rdSame(t *testing.T, a, b rdRecord) bool {
	if a.Code != b.Code || a.Reason != b.Reason || len(a.Pages) != len(b.Pages) || !maps.Equal(a.Meta, b.Meta) {
		return false
	}
	pa, pb := rdPages(t, a), rdPages(t, b)
	for i := range pa {
		if !proto.Equal(pa[i], pb[i]) {
			return false
		}
	}
	return true
}

// rdRows returns the rows of every page (the response's repeated message
// field), in order.
func rdRows(pages []proto.Message) []proto.Message {
	var out []proto.Message
	for _, p := range pages {
		r := p.ProtoReflect()
		fs := r.Descriptor().Fields()
		for i := 0; i < fs.Len(); i++ {
			if f := fs.Get(i); f.IsList() && f.Kind() == protoreflect.MessageKind {
				l := r.Get(f).List()
				for j := 0; j < l.Len(); j++ {
					out = append(out, l.Get(j).Message().Interface())
				}
			}
		}
	}
	return out
}

// rdNothing reports pages that hold no row, count or first activity.
func rdNothing(pages []proto.Message) bool {
	for _, p := range pages {
		switch x := p.(type) {
		case *indexerv2.CountResponse:
			if x.GetCount() != 0 {
				return false
			}
		case *indexerv2.GetTransactionHistoryResponse:
			for _, bucket := range x.GetBuckets() {
				if bucket.GetTransactionCount() != 0 {
					return false
				}
			}
		case *indexerv2.BatchFirstActivityResponse:
			for _, a := range x.GetActivities() {
				if a.GetTransaction() != nil {
					return false
				}
			}
		default:
			if len(rdRows([]proto.Message{p})) != 0 {
				return false
			}
		}
	}
	return true
}

func rdEnded(pages []proto.Message) bool {
	return len(pages) > 0 && rdPage(pages[len(pages)-1]).GetNextStartAfter() == nil
}

func rdTimedOutCode(r rdRecord) bool {
	switch {
	case codes.Code(r.Code) == codes.ResourceExhausted && r.Reason == "COUNT_BUDGET_EXCEEDED",
		codes.Code(r.Code) == codes.Unavailable && r.Reason == "DATASET_UNAVAILABLE",
		codes.Code(r.Code) == codes.DeadlineExceeded:
		return true
	}
	return false
}

// rdOverLimits reports a base answer that stopped at one of its limits: the
// statement timeout, the call deadline, or a count or scan budget.
func rdOverLimits(r rdRecord) bool {
	return rdTimedOutCode(r) || codes.Code(r.Code) == codes.ResourceExhausted && r.Reason == "READ_BUDGET_EXCEEDED"
}

// rdFinal is the page info of a read's last page.
func rdFinal(pages []proto.Message) *indexerv2.PageInfo {
	if len(pages) == 0 {
		return nil
	}
	return rdPage(pages[len(pages)-1])
}

// rdAllowed returns the class of an allowed difference between base and
// head, or "" when it is not one the corpus allows. raised is the base's
// answer with its limits raised, if one was recorded; need reports that the
// comparison needs one.
func rdAllowed(t *testing.T, base, head rdRecord, raised *rdRecord) (class string, need bool) {
	if head.Code != 0 {
		return "", false // the head never fails where the builds may differ
	}
	h := rdPages(t, head)
	switch base.Class {
	case rdInternalAnyParty:
		if rdOverLimits(base) {
			if raised == nil {
				return "", true
			}
			base = *raised
		}
		if base.Code != 0 {
			return "", false
		}
		b := rdPages(t, base)
		rb, rh := rdRows(b), rdRows(h)
		for i := 0; i < min(len(rb), len(rh)); i++ {
			if !proto.Equal(rb[i], rh[i]) {
				return "", false
			}
		}
		// A build that ended the range returned every call: the other must
		// end with the same calls and the same end, or, short of its page
		// cap, not have run past them.
		switch {
		case rdEnded(b) && rdEnded(h):
			if len(rb) != len(rh) || !proto.Equal(rdFinal(b), rdFinal(h)) {
				return "", false
			}
		case rdEnded(b):
			return "", false // the head stopped at its page cap: raise rdAllPages
		case rdEnded(h):
			if len(rb) > len(rh) {
				return "", false
			}
		}
		return rdInternalAnyParty, false
	case rdWeekFromStart:
		if base.Code != 0 {
			return "", false
		}
		b, hh := rdPages(t, base)[0].(*indexerv2.GetTransactionHistoryResponse), h[0].(*indexerv2.GetTransactionHistoryResponse)
		if !proto.Equal(b.GetPage(), hh.GetPage()) || len(b.GetBuckets()) != len(hh.GetBuckets()) || len(b.GetBuckets()) == 0 {
			return "", false
		}
		for i := range b.GetBuckets() {
			bb, hb := b.GetBuckets()[i], hh.GetBuckets()[i]
			if bb.GetStartTimestamp() != hb.GetStartTimestamp() || i > 0 && bb.GetTransactionCount() != hb.GetTransactionCount() || hb.GetTransactionCount() > bb.GetTransactionCount() {
				return "", false
			}
		}
		return rdWeekFromStart, false
	case rdMatchesNothing:
		if !rdNothing(h) || !rdEnded(h) {
			return "", false
		}
		b := rdPages(t, base)
		if rdOverLimits(base) || base.Code == 0 && !rdEnded(b) {
			// The base stopped at a limit or at the page cap before the end
			// of its range: its raised answer must end it alike.
			if raised == nil {
				return "", true
			}
			base, b = *raised, rdPages(t, *raised)
		}
		if base.Code != 0 || !rdNothing(b) || !rdEnded(b) {
			return "", false
		}
		// The end of the range is the same: END_OF_RANGE, RETENTION_FLOOR
		// or INDEX_FLOOR, and the anchor and floors with it.
		fb, fh := proto.Clone(rdFinal(b)).(*indexerv2.PageInfo), proto.Clone(rdFinal(h)).(*indexerv2.PageInfo)
		if !proto.Equal(fb, fh) {
			return "", false
		}
		return rdMatchesNothing, false
	}
	if rdOverLimits(base) {
		if raised == nil {
			return "", true
		}
		if !rdSame(t, *raised, head) {
			return "", false
		}
		if base.Class == rdHourBudget {
			return rdHourBudget, false
		}
		return rdTimedOut, false
	}
	return "", false
}

func TestReadDiffCompare(t *testing.T) {
	basePath, headPath := os.Getenv("READ_DIFF_BASE"), os.Getenv("READ_DIFF_HEAD")
	if basePath == "" || headPath == "" {
		t.Skip("READ_DIFF_BASE or READ_DIFF_HEAD is not set")
	}
	base, head := rdLoad(t, basePath), rdLoad(t, headPath)
	if len(base) != len(head) {
		t.Fatalf("%d base answers, %d head answers: not the same corpus", len(base), len(head))
	}
	raised := map[string]rdRecord{}
	if path := os.Getenv("READ_DIFF_BASE_RAISED"); path != "" {
		for _, r := range rdLoad(t, path) {
			raised[r.Name] = r
		}
	}
	var need []string
	allowed := map[string]int{}
	same := 0
	var unexplained []string
	for i := range base {
		b, h := base[i], head[i]
		if b.Name != h.Name || !bytes.Equal(b.Request, h.Request) {
			t.Fatalf("request %d differs between the runs: %q and %q", i, b.Name, h.Name)
		}
		if rdSame(t, b, h) {
			same++
			continue
		}
		var r *rdRecord
		if x, ok := raised[b.Name]; ok {
			r = &x
		}
		why, needs := rdAllowed(t, b, h, r)
		if needs {
			need = append(need, b.Name)
		}
		if why != "" {
			allowed[why]++
			if os.Getenv("READ_DIFF_VERBOSE") != "" {
				t.Logf("allowed (%s): %s", why, b.Name)
			}
			continue
		}
		unexplained = append(unexplained, fmt.Sprintf("%s: base %s %s %d pages %d rows; head %s %s %d pages %d rows",
			b.Name, codes.Code(b.Code), b.Reason, len(b.Pages), len(rdRows(rdPages(t, b))), codes.Code(h.Code), h.Reason, len(h.Pages), len(rdRows(rdPages(t, h)))))
	}
	var classes []string
	for k, v := range allowed {
		classes = append(classes, fmt.Sprintf("%s: %d", k, v))
	}
	sort.Strings(classes)
	t.Logf("%d requests compared: %d identical, %d different, %d of them allowed (%s)",
		len(base), same, len(base)-same, len(base)-same-len(unexplained), strings.Join(classes, "; "))
	if path := os.Getenv("READ_DIFF_NEED"); path != "" {
		if err := os.WriteFile(path, []byte(strings.Join(need, "\n")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if len(need) > 0 {
		t.Logf("%d answers need the base with its limits raised (READ_DIFF_NEED)", len(need))
	}
	for _, u := range unexplained {
		t.Error(u)
	}
}
