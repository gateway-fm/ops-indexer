package indexerv2

import (
	"bytes"
	"context"

	pb "github.com/gateway-fm/chain-indexer/gen/go/chain_indexer/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

// GetOPDeposit returns the deposit whose L2 transaction is the given hash.
// op_deposits is a CURRENT table, not history-partitioned: a deposit stays
// readable after its L2 transaction is pruned.
func (s *Service) GetOPDeposit(ctx context.Context, r *pb.GetOPDepositRequest) (*pb.GetOPDepositResponse, error) {
	if e := validateMessage(r); e != nil {
		return nil, e
	}
	if len(r.L2TransactionHash) != 32 {
		return nil, invalid("INVALID_FILTER")
	}
	v, e := s.begin(ctx, r, r.Read, nil)
	if e != nil {
		return nil, e
	}
	defer v.close()
	q := query{family: "deposits", retain: true, consistency: pb.Consistency_CONSISTENCY_CURRENT, where: `r.l2_tx_hash=@1@`, args: []any{hexString(r.L2TransactionHash)}}
	rows, p, e := v.scan(q, false)
	if e != nil {
		return nil, e
	}
	if len(rows) == 0 {
		return nil, failure(codes.NotFound, "OBJECT_NOT_FOUND")
	}
	if len(rows) > 1 {
		return nil, dataError()
	}
	p.NextStartAfter, p.EndedAt = nil, pb.EndedAt_ENDED_AT_END_OF_RANGE
	out := &pb.GetOPDepositResponse{Page: p, Deposit: rows[0].(*pb.OPDeposit)}
	if e = v.commit(); e != nil {
		return nil, e
	}
	return out, nil
}

// ListOPDeposits pages deposits by L1 block, then L2 transaction hash. Origins
// are stored checksummed, so they compare lowercased.
func (s *Service) ListOPDeposits(ctx context.Context, r *pb.ListOPDepositsRequest) (*pb.ListOPDepositsResponse, error) {
	if e := validateMessage(r); e != nil {
		return nil, e
	}
	if e := addresses(r.L1Origins); e != nil {
		return nil, e
	}
	if e := validateRange(r.L1BlockRange, nil); e != nil {
		return nil, e
	}
	if r.L1TransactionHash != nil && len(r.L1TransactionHash) != 32 {
		return nil, invalid("INVALID_FILTER")
	}
	v, e := s.begin(ctx, r, r.Read, r.Page)
	if e != nil {
		return nil, e
	}
	defer v.close()
	w := &sqlArgs{}
	if o := r.GetL1Origins(); o != nil {
		w.conditions = append(w.conditions, "lower(r.l1_tx_origin)=ANY("+w.add(addressTexts(o))+"::text[])")
	}
	if b := r.GetL1BlockRange(); b != nil {
		if b.FromBlock != nil {
			w.conditions = append(w.conditions, "r.l1_block_number>="+w.add(int64(*b.FromBlock)))
		}
		if b.ToBlock != nil {
			w.conditions = append(w.conditions, "r.l1_block_number<="+w.add(int64(*b.ToBlock)))
		}
	}
	// Hashes are stored lowercase, the form hexString writes, so the
	// comparison keeps idx_op_deposits_l1_tx usable.
	if h := r.L1TransactionHash; h != nil {
		w.conditions = append(w.conditions, "r.l1_tx_hash="+w.add(hexString(h)))
	}
	q := query{family: "deposits", page: r.Page, consistency: pb.Consistency_CONSISTENCY_CURRENT}
	q.where, q.args = w.where()
	q.match = func(m proto.Message) bool {
		x := m.(*pb.OPDeposit)
		return addressMatch(r.L1Origins, x.L1Origin) && (r.L1TransactionHash == nil || bytes.Equal(r.L1TransactionHash, x.L1TransactionHash))
	}
	rows, p, e := v.scan(q, false)
	if e != nil {
		return nil, e
	}
	terminalCurrent(p)
	out := &pb.ListOPDepositsResponse{Page: p}
	for _, m := range rows {
		out.Deposits = append(out.Deposits, m.(*pb.OPDeposit))
	}
	if e = v.commit(); e != nil {
		return nil, e
	}
	return out, nil
}

// ListTokenInventory pages one token's NFT ids in numeric order with their
// current owners. A burned id, owned by the zero address, is not inventory,
// as in V1.
func (s *Service) ListTokenInventory(ctx context.Context, r *pb.ListTokenInventoryRequest) (*pb.ListTokenInventoryResponse, error) {
	if e := validateMessage(r); e != nil {
		return nil, e
	}
	if len(r.TokenAddress) != 20 || r.TokenId != nil && !canonicalUint256(*r.TokenId) {
		return nil, invalid("INVALID_FILTER")
	}
	if k := r.GetPage().GetStartAfter(); k != nil && !bytes.Equal(k.GetInventory().GetTokenAddress(), r.TokenAddress) {
		return nil, invalid("INVALID_KEY")
	}
	v, e := s.begin(ctx, r, r.Read, r.Page)
	if e != nil {
		return nil, e
	}
	defer v.close()
	w := &sqlArgs{}
	w.conditions = append(w.conditions, "LOWER(r.token_address)="+w.add(hexString(r.TokenAddress)), "r.owner<>'0x0000000000000000000000000000000000000000'")
	if r.TokenId != nil {
		w.conditions = append(w.conditions, "r.token_id="+w.add(*r.TokenId)+"::numeric")
	}
	q := query{family: "inventory", page: r.Page, consistency: pb.Consistency_CONSISTENCY_CURRENT}
	q.where, q.args = w.where()
	rows, p, e := v.scan(q, false)
	if e != nil {
		return nil, e
	}
	terminalCurrent(p)
	out := &pb.ListTokenInventoryResponse{Page: p}
	for _, m := range rows {
		out.Items = append(out.Items, m.(*pb.InventoryItem))
	}
	if e = v.commit(); e != nil {
		return nil, e
	}
	return out, nil
}

// terminalCurrent marks the last page of a table that is not history
// partitioned as the end of its range: retention never removes its rows, so a
// retention or index floor would be the wrong reason for the end.
func terminalCurrent(p *pb.PageInfo) {
	if p.NextStartAfter == nil {
		p.EndedAt = pb.EndedAt_ENDED_AT_END_OF_RANGE
	}
}
