package indexerv2

import (
	"bytes"
	"strings"
	"testing"

	pb "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
)

func TestTransactionHashSetFilter(t *testing.T) {
	a, b := bytes.Repeat([]byte{1}, 32), bytes.Repeat([]byte{2}, 32)
	tx := &pb.Transaction{Key: &pb.TransactionKey{Hash: a}}
	if !matchesTx(&pb.TransactionFilter{TransactionHashes: &pb.HashSet{Hashes: [][]byte{b, a}}}, tx) {
		t.Fatal("member hash rejected")
	}
	if matchesTx(&pb.TransactionFilter{TransactionHashes: &pb.HashSet{Hashes: [][]byte{b}}}, tx) {
		t.Fatal("non-member hash accepted")
	}
	// Present and empty matches nothing, like other presence-sensitive sets.
	if matchesTx(&pb.TransactionFilter{TransactionHashes: &pb.HashSet{}}, tx) {
		t.Fatal("empty set matched")
	}
	if validateTx(&pb.TransactionFilter{TransactionHashes: &pb.HashSet{Hashes: [][]byte{{1}}}}) == nil {
		t.Fatal("short hash accepted")
	}
	many := make([][]byte, maxSet+1)
	for i := range many {
		many[i] = a
	}
	if validateTx(&pb.TransactionFilter{TransactionHashes: &pb.HashSet{Hashes: many}}) == nil {
		t.Fatal("oversized set accepted")
	}
	where, args := txSourceWhere(&pb.TransactionFilter{TransactionHash: a, TransactionHashes: &pb.HashSet{Hashes: [][]byte{a, b}}})
	if where != "r.hash=@1@ AND r.hash=ANY(@2@::text[])" || len(args) != 2 {
		t.Fatal("hash predicates not pushed into SQL", where, args)
	}
	if where, args := txSourceWhere(nil); where != "" || len(args) != 0 {
		t.Fatal("absent filter produced SQL", where)
	}
}

// Address filters run in SQL, so the 20,000-row scan budget counts matching
// rows rather than every raw row a sparse filter would otherwise walk.
func TestAddressFiltersPushIntoSQL(t *testing.T) {
	a, b := bytes.Repeat([]byte{0xab}, 20), bytes.Repeat([]byte{0xcd}, 20)
	set := &pb.AddressSet{Addresses: [][]byte{a, b}}
	where, args := txSourceWhere(&pb.TransactionFilter{AnyParty: set, From: set, To: set})
	want := "(r.from_address=ANY(@1@::text[]) OR r.to_address=ANY(@1@::text[]) OR r.to_address IS NULL) AND r.from_address=ANY(@2@::text[]) AND r.to_address=ANY(@3@::text[])"
	if where != want || len(args) != 3 {
		t.Fatalf("transaction address predicates\n got %s\nwant %s", where, want)
	}
	if got := args[0].([]string); len(got) != 2 || got[0] != "0x"+strings.Repeat("ab", 20) {
		t.Fatal("addresses must use the stored lowercase form", got)
	}
	where, branches, args := transferSourceQuery(&pb.TransferFilter{AnyParty: set, From: set, To: set, Tokens: set})
	want = "r.from_address=ANY(@3@::text[]) AND r.to_address=ANY(@4@::text[]) AND r.token_address=ANY(@5@::text[])"
	if where != want || len(args) != 5 || strings.Join(branches, " | ") != "r.from_address=ANY(@1@::text[]) | r.to_address=ANY(@2@::text[])" {
		t.Fatalf("transfer address predicates\n got %s %q\nwant %s", where, branches, want)
	}
	// A scan reads the first OR group as branches, one index each, and a
	// single address with = so its index reads in block order (RD-1721).
	one := &pb.AddressSet{Addresses: [][]byte{a}}
	where, branches, args = txSourceQuery(&pb.TransactionFilter{AnyParty: one, MatchAny: &pb.TransactionMatchAny{From: set, To: one}})
	if strings.Join(branches, " | ") != "r.from_address=@1@ | r.to_address=@2@ | r.to_address IS NULL" ||
		where != "(r.from_address=ANY(@3@::text[]) OR r.to_address=@4@)" || len(args) != 4 || args[0] != "0x"+strings.Repeat("ab", 20) {
		t.Fatalf("scan transaction predicates: where %s branches %q args %v", where, branches, args)
	}
	where, branches, _ = txSourceQuery(&pb.TransactionFilter{MatchAny: &pb.TransactionMatchAny{From: one}})
	if where != "(r.from_address=@1@)" || branches != nil {
		t.Fatalf("a single alternative is a condition, not a branch: %s %q", where, branches)
	}
	if where, branches, _ = txSourceQuery(&pb.TransactionFilter{MatchAny: &pb.TransactionMatchAny{}}); where != "FALSE" || branches != nil {
		t.Fatal("empty match_any must match nothing", where, branches)
	}
	where, branches, _ = internalSourceQuery(&pb.InternalFilter{AnyParty: one})
	if where != "" || strings.Join(branches, " | ") != "r.from_address=@1@ | r.to_address=@2@" {
		t.Fatalf("internal any_party not pushed into SQL: %s %q", where, branches)
	}
	// A creation's contract address is a correlated lookup: every creation
	// passes the SQL prefilter and matchesTx decides it exactly.
	creation := &pb.Transaction{Key: &pb.TransactionKey{Hash: bytes.Repeat([]byte{1}, 32)}, From: bytes.Repeat([]byte{9}, 20), ContractAddress: a}
	if !matchesTx(&pb.TransactionFilter{AnyParty: &pb.AddressSet{Addresses: [][]byte{a}}}, creation) {
		t.Fatal("created contract no longer matches any_party")
	}
}
