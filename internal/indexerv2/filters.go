package indexerv2

import (
	"bytes"
	"fmt"
	"github.com/jackc/pgx/v5"
	"math"
	"strings"

	pb "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
)

func addresses(s *pb.AddressSet) error {
	if s == nil {
		return nil
	}
	if len(s.Addresses) > maxSet {
		return invalid("FILTER_SET_TOO_LARGE")
	}
	for _, a := range s.Addresses {
		if len(a) != 20 {
			return invalid("INVALID_FILTER")
		}
	}
	return nil
}
func hashes(s *pb.HashSet) error {
	if s == nil {
		return nil
	}
	if len(s.Hashes) > maxSet {
		return invalid("FILTER_SET_TOO_LARGE")
	}
	for _, a := range s.Hashes {
		if len(a) != 32 {
			return invalid("INVALID_FILTER")
		}
	}
	return nil
}
func addressMatch(s *pb.AddressSet, vs ...[]byte) bool {
	if s == nil {
		return true
	}
	for _, a := range s.Addresses {
		for _, v := range vs {
			if bytes.Equal(a, v) {
				return true
			}
		}
	}
	return false
}
func hashMatch(s *pb.HashSet, b []byte) bool {
	if s == nil {
		return true
	}
	for _, a := range s.Hashes {
		if bytes.Equal(a, b) {
			return true
		}
	}
	return false
}
func validateTx(f *pb.TransactionFilter) error {
	if f == nil {
		return nil
	}
	for _, s := range []*pb.AddressSet{f.AnyParty, f.From, f.To, f.MatchAny.GetFrom(), f.MatchAny.GetTo()} {
		if e := addresses(s); e != nil {
			return e
		}
	}
	if f.TransactionHash != nil && len(f.TransactionHash) != 32 {
		return invalid("INVALID_FILTER")
	}
	for _, s := range []*pb.HashSet{f.TransactionHashes, f.MatchAny.GetTransactionHashes()} {
		if e := hashes(s); e != nil {
			return e
		}
	}
	if f.TransactionTypes != nil && len(f.TransactionTypes.Types) > maxSet {
		return invalid("FILTER_SET_TOO_LARGE")
	}
	if d := f.Destinations; d != nil {
		if len(d.Intervals)+len(d.Creations) > maxPredicates {
			return invalid("FILTER_SET_TOO_LARGE")
		}
		for _, i := range d.Intervals {
			if i == nil || len(i.ToAddress) != 20 || i.From == nil || i.To == nil || i.From.BlockNumber > math.MaxInt64 || i.To.BlockNumber > math.MaxInt64 || positionLess(i.To, i.From) {
				return invalid("INVALID_FILTER")
			}
		}
		for _, c := range d.Creations {
			if c == nil || c.Transaction == nil || len(c.Transaction.Hash) != 32 || c.Transaction.BlockNumber > math.MaxInt64 {
				return invalid("INVALID_FILTER")
			}
		}
	}
	return validateRange(f.BlockRange, f.TimeRange)
}
func validateRange(b *pb.BlockRange, t *pb.TimeRange) error {
	if b != nil && (b.FromBlock != nil && *b.FromBlock > math.MaxInt64 || b.ToBlock != nil && *b.ToBlock > math.MaxInt64 || b.FromBlock != nil && b.ToBlock != nil && *b.FromBlock > *b.ToBlock) {
		return invalid("INVALID_FILTER")
	}
	if t != nil && (t.FromTimestamp != nil && *t.FromTimestamp > math.MaxInt64 || t.ToTimestamp != nil && *t.ToTimestamp > math.MaxInt64 || t.FromTimestamp != nil && t.ToTimestamp != nil && *t.FromTimestamp > *t.ToTimestamp) {
		return invalid("INVALID_FILTER")
	}
	return nil
}
func positionLess(a, b *pb.TransactionPosition) bool {
	return a.BlockNumber < b.BlockNumber || a.BlockNumber == b.BlockNumber && a.TransactionIndex < b.TransactionIndex
}

// sqlArgs collects SQL parameters as @n@ placeholders for snapshot.scan.
type sqlArgs struct {
	conditions []string
	args       []any
}

func (w *sqlArgs) add(v any) string {
	w.args = append(w.args, v)
	return fmt.Sprintf("@%d@", len(w.args))
}
func (w *sqlArgs) where() (string, []any) { return strings.Join(w.conditions, " AND "), w.args }

// Addresses are stored lowercase (migration 005), the form hexString writes.
func addressTexts(s *pb.AddressSet) []string {
	out := make([]string, 0, len(s.Addresses))
	for _, a := range s.Addresses {
		out = append(out, hexString(a))
	}
	return out
}

func hashTexts(s *pb.HashSet) []string {
	out := make([]string, 0, len(s.GetHashes()))
	for _, h := range s.GetHashes() {
		out = append(out, hexString(h))
	}
	return out
}

// txSourceWhere pushes exact hash and address predicates into SQL, so a hash
// set is an index lookup and the scan budget counts matching rows, not every
// raw row a sparse filter walks. A creation's contract address is a correlated
// lookup, so any_party admits every creation. matchesTx still decides every
// returned row exactly; SQL only narrows.
func txSourceWhere(f *pb.TransactionFilter) (string, []any) {
	w := &sqlArgs{}
	if h := f.GetTransactionHash(); h != nil {
		w.conditions = append(w.conditions, "r.hash="+w.add(hexString(h)))
	}
	if s := f.GetTransactionHashes(); s != nil {
		w.conditions = append(w.conditions, "r.hash=ANY("+w.add(hashTexts(s))+"::text[])")
	}
	if s := f.GetAnyParty(); s != nil {
		p := w.add(addressTexts(s))
		w.conditions = append(w.conditions, "(r.from_address=ANY("+p+"::text[]) OR r.to_address=ANY("+p+"::text[]) OR r.to_address IS NULL)")
	}
	if s := f.GetFrom(); s != nil {
		w.conditions = append(w.conditions, "r.from_address=ANY("+w.add(addressTexts(s))+"::text[])")
	}
	if s := f.GetTo(); s != nil {
		w.conditions = append(w.conditions, "r.to_address=ANY("+w.add(addressTexts(s))+"::text[])")
	}
	if m := f.GetMatchAny(); m != nil {
		var alternatives []string
		if set := m.GetFrom(); len(set.GetAddresses()) > 0 {
			alternatives = append(alternatives, "r.from_address=ANY("+w.add(addressTexts(set))+"::text[])")
		}
		if set := m.GetTo(); len(set.GetAddresses()) > 0 {
			alternatives = append(alternatives, "r.to_address=ANY("+w.add(addressTexts(set))+"::text[])")
		}
		if set := m.GetTransactionHashes(); len(set.GetHashes()) > 0 {
			alternatives = append(alternatives, "r.hash=ANY("+w.add(hashTexts(set))+"::text[])")
		}
		if len(alternatives) == 0 {
			w.conditions = append(w.conditions, "FALSE")
		} else {
			w.conditions = append(w.conditions, "("+strings.Join(alternatives, " OR ")+")")
		}
	}
	return w.where()
}

// minScanWindow is the smallest first window windowFor returns; a set with
// at most windowMinRows rows reads unwindowed: sorting them all costs less
// than the statements windows add.
const (
	minScanWindow = 4096
	windowMinRows = 2000
)

// windowFor sizes the first block window of a page filtered by address sets,
// from the addresses' stored counts (column of address_stats): about two
// pages of rows at the set's average density. No index returns an address
// set's rows in block order, and a page of a busy address must not sort the
// rows of its whole history; a sparse set, whose rows a page reaches only
// across most of the history, reads unwindowed (0). small reports a set of at
// most windowMinRows rows, which reads them all in one statement
// (query.readFew).
func (v *snapshot) windowFor(column string, page *pb.PageRequest, sets ...*pb.AddressSet) (window uint64, small bool, err error) {
	var addresses []string
	for _, s := range sets {
		if s != nil {
			addresses = append(addresses, addressTexts(s)...)
		}
	}
	if len(addresses) == 0 {
		return 0, false, nil
	}
	var rows int64
	if e := v.tx.QueryRow(v.ctx, `SELECT COALESCE(sum(`+column+`),0)::bigint FROM address_stats WHERE address=ANY($1::text[])`, addresses).Scan(&rows); e != nil {
		return 0, false, mapError(v.ctx, e)
	}
	if rows <= windowMinRows {
		return 0, true, nil
	}
	low := max(v.history, v.runFloor)
	if v.anchor.BlockNumber < low {
		return 0, false, nil
	}
	span := v.anchor.BlockNumber - low + 1
	size := uint64(25)
	if n := page.GetPageSize(); n > 0 {
		size = min(uint64(n), 100)
	}
	w := 2 * (size + 1) * span / uint64(rows)
	if w >= span/2 {
		return 0, false, nil
	}
	return max(w, minScanWindow), false, nil
}

// scanAddresses is col=ANY(set), or col=value for a single address: with an
// equality the (col, block_number) index reads in block order, so a page stops
// after its rows instead of sorting every row of the address's history.
func (w *sqlArgs) scanAddresses(col string, s *pb.AddressSet) string {
	if len(s.GetAddresses()) == 1 {
		return col + "=" + w.add(hexString(s.Addresses[0]))
	}
	return col + "=ANY(" + w.add(addressTexts(s)) + "::text[])"
}

// or adds alternatives ORed together. The first group of a scan becomes its
// branches (query.branches), each read on its own index; later ones stay in
// the shared conditions.
func (w *sqlArgs) or(branches *[]string, alternatives ...string) {
	if len(alternatives) > 1 && *branches == nil {
		*branches = alternatives
		return
	}
	w.conditions = append(w.conditions, "("+strings.Join(alternatives, " OR ")+")")
}

// txSourceQuery is txSourceWhere for a list or a count read by snapshot.scan:
// the same predicates, with the first OR group (any_party, else match_any)
// as the scan's branches and a single address compared with =.
func txSourceQuery(f *pb.TransactionFilter) (string, []string, []any) {
	return txSourceQueryIn(f, nil)
}

// txHashes returns the transaction hashes every row must match (transaction_hash
// and transaction_hashes), in the stored form. match_any's hashes are one
// alternative among others and pin nothing.
func txHashes(f *pb.TransactionFilter) []string {
	var out []string
	if h := f.GetTransactionHash(); h != nil {
		out = append(out, hexString(h))
	}
	return append(out, hashTexts(f.GetTransactionHashes())...)
}

// txSource is txSourceQuery with the hashes every row must match resolved to
// their blocks first (hashBlocks): the scan then reads only those blocks
// (query.pinned) instead of every partition's hash key.
func (v *snapshot) txSource(f *pb.TransactionFilter) (query, error) {
	q := query{}
	hashes := txHashes(f)
	if len(hashes) == 0 {
		q.where, q.branches, q.args = txSourceQueryIn(f, nil)
		return q, nil
	}
	blocks, e := v.hashBlocks(hashes, f.GetBlockRange(), nil)
	if e != nil {
		return q, e
	}
	q.where, q.branches, q.args = txSourceQueryIn(f, blocks)
	q.pinned = blocks
	if len(blocks) == 0 {
		q.pinned = []int64{}
	}
	return q, nil
}

// txSourceQueryIn is txSourceQuery with each hash predicate limited to blocks
// when blocks is not nil.
func txSourceQueryIn(f *pb.TransactionFilter, blocks []int64) (string, []string, []any) {
	w := &sqlArgs{}
	var branches []string
	inBlocks := func(predicate string) string {
		if blocks == nil {
			return predicate
		}
		return "(" + predicate + " AND r.block_number=ANY(" + w.add(blocks) + "::bigint[]))"
	}
	if h := f.GetTransactionHash(); h != nil {
		w.conditions = append(w.conditions, inBlocks("r.hash="+w.add(hexString(h))))
	}
	if s := f.GetTransactionHashes(); s != nil {
		w.conditions = append(w.conditions, inBlocks("r.hash=ANY("+w.add(hashTexts(s))+"::text[])"))
	}
	if s := f.GetAnyParty(); s != nil {
		w.or(&branches, w.scanAddresses("r.from_address", s), w.scanAddresses("r.to_address", s), "r.to_address IS NULL")
	}
	if s := f.GetFrom(); s != nil {
		w.conditions = append(w.conditions, w.scanAddresses("r.from_address", s))
	}
	if s := f.GetTo(); s != nil {
		w.conditions = append(w.conditions, w.scanAddresses("r.to_address", s))
	}
	if m := f.GetMatchAny(); m != nil {
		var alternatives []string
		if set := m.GetFrom(); len(set.GetAddresses()) > 0 {
			alternatives = append(alternatives, w.scanAddresses("r.from_address", set))
		}
		if set := m.GetTo(); len(set.GetAddresses()) > 0 {
			alternatives = append(alternatives, w.scanAddresses("r.to_address", set))
		}
		if set := m.GetTransactionHashes(); len(set.GetHashes()) > 0 {
			alternatives = append(alternatives, "r.hash=ANY("+w.add(hashTexts(set))+"::text[])")
		}
		if len(alternatives) == 0 {
			w.conditions = append(w.conditions, "FALSE")
		} else {
			w.or(&branches, alternatives...)
		}
	}
	where, args := w.where()
	return where, branches, args
}

// txMatchesNothing reports a filter no transaction matches through a set
// decided in Go: an empty transaction_types or destinations set, or an empty
// any_party set (whose SQL still admits every creation). A read would
// otherwise scan rows up to its budget to find none.
func txMatchesNothing(f *pb.TransactionFilter) bool {
	return f.GetTransactionTypes() != nil && len(f.TransactionTypes.Types) == 0 ||
		f.GetDestinations() != nil && len(f.Destinations.Intervals) == 0 && len(f.Destinations.Creations) == 0 ||
		f.GetAnyParty() != nil && len(f.AnyParty.Addresses) == 0
}
func matchesTx(f *pb.TransactionFilter, t *pb.Transaction) bool {
	if f == nil {
		return true
	}
	if !addressMatch(f.AnyParty, t.From, t.To, t.ContractAddress) || !addressMatch(f.From, t.From) || !addressMatch(f.To, t.To) {
		return false
	}
	if m := f.MatchAny; m != nil &&
		!(m.From != nil && addressMatch(m.From, t.From) ||
			m.To != nil && addressMatch(m.To, t.To) ||
			m.TransactionHashes != nil && hashMatch(m.TransactionHashes, t.Key.Hash)) {
		return false
	}
	if f.TransactionHash != nil && !bytes.Equal(f.TransactionHash, t.Key.Hash) {
		return false
	}
	if !hashMatch(f.TransactionHashes, t.Key.Hash) {
		return false
	}
	if s := f.TransactionTypes; s != nil {
		found := false
		for _, n := range s.Types {
			if n == t.GetTransactionType() {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if r := f.TimeRange; r != nil {
		if r.FromTimestamp != nil && t.BlockTimestamp < *r.FromTimestamp || r.ToTimestamp != nil && t.BlockTimestamp > *r.ToTimestamp {
			return false
		}
	}
	if d := f.Destinations; d != nil {
		matched := false
		p := &pb.TransactionPosition{BlockNumber: t.Key.BlockNumber, TransactionIndex: t.Key.TransactionIndex}
		for _, i := range d.Intervals {
			if bytes.Equal(t.To, i.ToAddress) && !positionLess(p, i.From) && positionLess(p, i.To) {
				matched = true
				break
			}
		}
		if !matched {
			for _, c := range d.Creations {
				if t.To == nil && c.Transaction.BlockNumber == t.Key.BlockNumber && c.Transaction.TransactionIndex == t.Key.TransactionIndex && bytes.Equal(c.Transaction.Hash, t.Key.Hash) {
					matched = true
					break
				}
			}
		}
		if !matched {
			return false
		}
	}
	return true
}
func validateLog(f *pb.LogFilter) error {
	if f == nil {
		return nil
	}
	if e := addresses(f.Addresses); e != nil {
		return e
	}
	for _, s := range []*pb.HashSet{f.Topic0, f.Topic1, f.Topic2, f.Topic3, f.TransactionHashes, f.AnyIndexedTopic} {
		if e := hashes(s); e != nil {
			return e
		}
	}
	if f.TransactionHash != nil && len(f.TransactionHash) != 32 || f.BlockNumber != nil && *f.BlockNumber > math.MaxInt64 {
		return invalid("INVALID_FILTER")
	}
	if e := validateRange(f.BlockRange, nil); e != nil {
		return e
	}
	// topic1-3 have no index, so any_indexed_topic needs a narrower selector
	// that does: transaction hashes, one block, or a bounded block range.
	if f.AnyIndexedTopic != nil && f.TransactionHashes == nil && f.TransactionHash == nil && f.BlockNumber == nil {
		b := f.BlockRange
		if b == nil || b.FromBlock == nil || b.ToBlock == nil || *b.ToBlock-*b.FromBlock >= maxIndexedTopicBlocks {
			return invalid("INVALID_FILTER")
		}
	}
	return nil
}

// maxIndexedTopicBlocks bounds the block range an any_indexed_topic filter
// may scan without a transaction-hash selector.
const maxIndexedTopicBlocks = 1000

// targetsTxWhere narrows a transaction scan to the rows an aggregate's targets
// sent or received, the addresses its matcher compares, and adds the filter's
// own SQL predicates. The sender and recipient indexes then bound the scan
// budget by the targets' rows instead of every transaction in the range.
// A creation's To is empty, so creations are admitted only by sender.
func targetsTxWhere(targets *pb.AddressSet, f *pb.TransactionFilter) (string, []any) {
	where, args := txSourceWhere(f)
	args = append(args, addressTexts(targets))
	p := fmt.Sprintf("@%d@", len(args))
	cond := "(r.from_address=ANY(" + p + "::text[]) OR r.to_address=ANY(" + p + "::text[]))"
	if where == "" {
		return cond, args
	}
	return where + " AND " + cond, args
}

// logTopicColumns are the log topic columns, in topic order.
var logTopicColumns = [4]string{"r.topic0", "r.topic1", "r.topic2", "r.topic3"}

// logSourceWhere pushes the log filter's exact predicates into SQL, so the
// address and topic indexes narrow the candidates and the scan budget counts
// matching rows, not every log a selective filter walks. Addresses and
// topics are stored lowercase, the form hexString writes. matchesLog still
// checks every predicate on the rows that come back. hashBlocks, when not
// nil, are the blocks holding f.TransactionHashes (see snapshot.logSource).
func logSourceWhere(f *pb.LogFilter, hashBlocks []int64) (string, []any) {
	w := &sqlArgs{}
	if s := f.GetAddresses(); s != nil {
		w.conditions = append(w.conditions, "r.address=ANY("+w.add(addressTexts(s))+"::text[])")
	}
	for i, s := range []*pb.HashSet{f.GetTopic0(), f.GetTopic1(), f.GetTopic2(), f.GetTopic3()} {
		if s != nil {
			w.conditions = append(w.conditions, logTopicColumns[i]+"=ANY("+w.add(hashTexts(s))+"::text[])")
		}
	}
	if h := f.GetTransactionHash(); h != nil {
		w.conditions = append(w.conditions, "r.tx_hash="+w.add(hexString(h)))
	}
	if s := f.GetTransactionHashes(); s != nil {
		w.conditions = append(w.conditions, "r.tx_hash=ANY("+w.add(hashTexts(s))+"::text[])")
		if hashBlocks != nil {
			w.conditions = append(w.conditions, "r.block_number=ANY("+w.add(hashBlocks)+"::bigint[])")
		}
	}
	if s := f.GetAnyIndexedTopic(); s != nil {
		p := w.add(hashTexts(s))
		w.conditions = append(w.conditions, "(r.topic1=ANY("+p+"::text[]) OR r.topic2=ANY("+p+"::text[]) OR r.topic3=ANY("+p+"::text[]))")
	}
	if f != nil && f.BlockNumber != nil {
		w.conditions = append(w.conditions, "r.block_number="+w.add(int64(*f.BlockNumber)))
	}
	return w.where()
}
func matchesLog(f *pb.LogFilter, r *pb.Log) bool {
	if f == nil {
		return true
	}
	return addressMatch(f.Addresses, r.Address) && hashMatch(f.Topic0, r.Topic0) && hashMatch(f.Topic1, r.Topic1) && hashMatch(f.Topic2, r.Topic2) && hashMatch(f.Topic3, r.Topic3) && (f.TransactionHash == nil || bytes.Equal(f.TransactionHash, r.TransactionHash)) && hashMatch(f.TransactionHashes, r.TransactionHash) && anyIndexedTopicMatch(f.AnyIndexedTopic, r) && (f.BlockNumber == nil || *f.BlockNumber == r.Key.BlockNumber)
}

// anyIndexedTopicMatch reports whether topic1, topic2 or topic3 is in s. An
// absent set matches every log; an absent topic never matches a present set.
func anyIndexedTopicMatch(s *pb.HashSet, r *pb.Log) bool {
	if s == nil {
		return true
	}
	for _, t := range [][]byte{r.Topic1, r.Topic2, r.Topic3} {
		if t != nil && hashMatch(s, t) {
			return true
		}
	}
	return false
}
func validateTransfer(f *pb.TransferFilter) error {
	if f == nil {
		return nil
	}
	for _, s := range []*pb.AddressSet{f.AnyParty, f.From, f.To, f.Tokens} {
		if e := addresses(s); e != nil {
			return e
		}
	}
	if f.TransactionHash != nil && len(f.TransactionHash) != 32 || f.BlockNumber != nil && *f.BlockNumber > math.MaxInt64 {
		return invalid("INVALID_FILTER")
	}
	if f.TokenKind != nil && transferTokenKind(*f.TokenKind) == "" {
		return invalid("INVALID_FILTER")
	}
	return validateRange(f.BlockRange, nil)
}
func transferTokenKind(kind pb.TokenKind) string {
	switch kind {
	case pb.TokenKind_TOKEN_KIND_ERC20:
		return "ERC20"
	case pb.TokenKind_TOKEN_KIND_ERC721:
		return "ERC721"
	case pb.TokenKind_TOKEN_KIND_ERC1155:
		return "ERC1155"
	default:
		return ""
	}
}

// List and Count narrow the same source population before seek/scan budgets.
// The matching guard also checks the typed field on every returned fact.
// transferSourceQuery pushes exact predicates into SQL for snapshot.scan;
// matchesTransfer still decides every returned row. any_party reads as two
// branches (sender, recipient), and a single address compares with =.
func transferSourceQuery(f *pb.TransferFilter) (string, []string, []any) {
	w := &sqlArgs{}
	var branches []string
	if s := f.GetAnyParty(); s != nil {
		w.or(&branches, w.scanAddresses("r.from_address", s), w.scanAddresses("r.to_address", s))
	}
	if s := f.GetFrom(); s != nil {
		w.conditions = append(w.conditions, w.scanAddresses("r.from_address", s))
	}
	if s := f.GetTo(); s != nil {
		w.conditions = append(w.conditions, w.scanAddresses("r.to_address", s))
	}
	if s := f.GetTokens(); s != nil {
		w.conditions = append(w.conditions, w.scanAddresses("r.token_address", s))
	}
	if f.GetTransactionHash() != nil {
		w.conditions = append(w.conditions, "r.tx_hash="+w.add(hexString(f.GetTransactionHash())))
	}
	if f != nil && f.BlockNumber != nil {
		w.conditions = append(w.conditions, "r.block_number="+w.add(int64(*f.BlockNumber)))
	}
	if f != nil && f.TokenKind != nil {
		w.conditions = append(w.conditions, "r.token_type="+w.add(transferTokenKind(*f.TokenKind)))
	}
	where, args := w.where()
	return where, branches, args
}

// internalSourceQuery pushes the internal-call filter into SQL for
// snapshot.scan; matchesInternal still decides every returned row. Without it a
// sparse any_party walks the whole feed in Go.
func internalSourceQuery(f *pb.InternalFilter) (string, []string, []any) {
	w := &sqlArgs{}
	var branches []string
	if s := f.GetAnyParty(); s != nil {
		w.or(&branches, w.scanAddresses("r.from_address", s), w.scanAddresses("r.to_address", s))
	}
	if h := f.GetTransactionHash(); h != nil {
		w.conditions = append(w.conditions, "r.tx_hash="+w.add(hexString(h)))
	}
	if f != nil && f.BlockNumber != nil {
		w.conditions = append(w.conditions, "r.block_number="+w.add(int64(*f.BlockNumber)))
	}
	where, args := w.where()
	return where, branches, args
}
func matchesTransfer(f *pb.TransferFilter, r *pb.TokenTransfer) bool {
	if f == nil {
		return true
	}
	return addressMatch(f.AnyParty, r.From, r.To) && addressMatch(f.From, r.From) && addressMatch(f.To, r.To) && addressMatch(f.Tokens, r.TokenAddress) && (f.TransactionHash == nil || bytes.Equal(f.TransactionHash, r.TransactionHash)) && (f.BlockNumber == nil || *f.BlockNumber == r.Key.BlockNumber) && (f.TokenKind == nil || transferTokenKind(*f.TokenKind) == r.TokenType)
}
func validateInternal(f *pb.InternalFilter) error {
	if f == nil {
		return nil
	}
	if e := addresses(f.AnyParty); e != nil {
		return e
	}
	if f.TransactionHash != nil && len(f.TransactionHash) != 32 || f.BlockNumber != nil && *f.BlockNumber > math.MaxInt64 {
		return invalid("INVALID_FILTER")
	}
	return validateRange(f.BlockRange, nil)
}
func matchesInternal(f *pb.InternalFilter, r *pb.InternalTransaction) bool {
	if f == nil {
		return true
	}
	return addressMatch(f.AnyParty, r.From, r.To) && (f.TransactionHash == nil || bytes.Equal(f.TransactionHash, r.Key.TransactionHash)) && (f.BlockNumber == nil || *f.BlockNumber == r.Key.BlockNumber)
}
func containsFold(s, q string) bool { return strings.Contains(strings.ToLower(s), strings.ToLower(q)) }

// logSource is logSourceWhere with the transaction-hash set resolved, inside
// this snapshot, to the retained blocks that hold those transactions. logs has
// no tx_hash index by default; its (block_number, log_index) key then seeks
// those blocks instead of walking the retained history. A hash with no
// retained transaction contributes no block, so it matches no log.
func (v *snapshot) logSource(f *pb.LogFilter) (string, []any, error) {
	where, args, _, e := v.logQuery(f)
	return where, args, e
}

// logQuery is logSource that also returns the resolved blocks (nil without a
// transaction-hash set), for query.pinned.
func (v *snapshot) logQuery(f *pb.LogFilter) (string, []any, []int64, error) {
	s := f.GetTransactionHashes()
	if s == nil {
		where, args := logSourceWhere(f, nil)
		return where, args, nil, nil
	}
	blocks := []int64{}
	if len(s.Hashes) > 0 {
		var e error
		if blocks, e = v.hashBlocks(hashTexts(s), f.GetBlockRange(), f.BlockNumber); e != nil {
			return "", nil, nil, e
		}
	}
	where, args := logSourceWhere(f, blocks)
	return where, args, blocks, nil
}

// hashBlocksWindow is the first block window hashBlocks probes below the
// anchor; up to hashBlocksDirect hashes are probed in one statement instead.
var (
	hashBlocksWindow uint64 = 1 << 16
	hashBlocksDirect        = 64
)

// hashBlocks returns the retained blocks holding the given transactions,
// within the filter's block range or block when it has one. A hash key is per
// partition, so every hash probes every partition the read reaches. The read
// therefore goes newest first, in block windows that double, and a hash
// leaves the set once found: a set of recent transactions resolves in the
// newest partitions, and only a hash not yet found reaches older ones. Each
// window is planned for its own bounds, so its plan holds only its
// partitions: a cached plan, chosen without the bounds, reads every
// partition's block index instead of the hash key. A transaction hash is in
// at most one retained block of a consistent dataset. One stored in more
// (hash keys are per partition) resolves to its newest block in the range on
// both paths, and in windows also to an older block in the same window; the
// read then returns that copy too, as it does any copy in a block another
// hash resolves to.
func (v *snapshot) hashBlocks(hashes []string, r *pb.BlockRange, block *uint64) ([]int64, error) {
	lo, hi := max(v.runFloor, v.history), v.anchor.BlockNumber
	if r != nil && r.FromBlock != nil {
		lo = max(lo, *r.FromBlock)
	}
	if r != nil && r.ToBlock != nil {
		hi = min(hi, *r.ToBlock)
	}
	if block != nil {
		lo, hi = max(lo, *block), min(hi, *block)
	}
	blocks := []int64{}
	seen := map[int64]bool{}
	if len(hashes) <= hashBlocksDirect {
		// A few hashes: one statement over every partition's hash key, with
		// no block bounds, so its cached plan reads the hash keys; the bounds
		// apply to the rows it returns.
		rows, e := v.tx.Query(v.ctx, `SELECT hash, block_number FROM transactions WHERE hash=ANY($1::text[])`, hashes)
		if e != nil {
			return nil, mapError(v.ctx, e)
		}
		defer rows.Close()
		newest := map[string]int64{}
		for rows.Next() {
			var h string
			var n int64
			if e = rows.Scan(&h, &n); e != nil {
				return nil, mapError(v.ctx, e)
			}
			if n < 0 {
				return nil, dataError()
			}
			if b, ok := newest[h]; uint64(n) >= lo && uint64(n) <= hi && (!ok || n > b) {
				newest[h] = n
			}
		}
		rows.Close()
		if e = rows.Err(); e != nil {
			return nil, mapError(v.ctx, e)
		}
		for _, n := range newest {
			if !seen[n] {
				seen[n] = true
				blocks = append(blocks, n)
			}
		}
		return blocks, nil
	}
	remaining := hashes
	for width, top := hashBlocksWindow, hi; len(remaining) > 0 && lo <= top; width *= 2 {
		bottom := lo
		if top-lo >= width {
			bottom = top - width + 1
		}
		rows, e := v.tx.Query(v.ctx, `SELECT hash, block_number FROM transactions WHERE hash=ANY($1::text[]) AND block_number BETWEEN $2 AND $3`,
			pgx.QueryExecModeSimpleProtocol, remaining, int64(bottom), int64(top))
		if e != nil {
			return nil, mapError(v.ctx, e)
		}
		found := map[string]bool{}
		for rows.Next() {
			var h string
			var n int64
			if e = rows.Scan(&h, &n); e != nil {
				rows.Close()
				return nil, mapError(v.ctx, e)
			}
			if n < 0 {
				rows.Close()
				return nil, dataError()
			}
			found[h] = true
			if !seen[n] {
				seen[n] = true
				blocks = append(blocks, n)
			}
		}
		rows.Close()
		if e = rows.Err(); e != nil {
			return nil, mapError(v.ctx, e)
		}
		if len(found) > 0 {
			left := make([]string, 0, len(remaining)-len(found))
			for _, h := range remaining {
				if !found[h] {
					left = append(left, h)
				}
			}
			remaining = left
		}
		if bottom == lo {
			break
		}
		top = bottom - 1
	}
	return blocks, nil
}
