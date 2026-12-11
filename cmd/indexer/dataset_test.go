package main

import (
	"context"
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/gateway-fm/chain-indexer/internal/db"
	"github.com/gateway-fm/chain-indexer/internal/rpc"
	"github.com/gateway-fm/chain-indexer/internal/types"
	"github.com/gateway-fm/chain-indexer/pkg/eth/common"
	"github.com/gateway-fm/chain-indexer/pkg/eth/hexutil"
	"github.com/stretchr/testify/require"
)

type identityTestNode struct {
	chain        *big.Int
	hash         string
	err          error
	genesisBlock uint64
}

type genesisTestNode struct{ block *rpc.RawBlock }

func (n genesisTestNode) RawBlockByNumber(_ context.Context, number uint64) (*rpc.RawBlock, error) {
	if number != 0 {
		return nil, errors.New("wrong block requested")
	}
	return n.block, nil
}

type genesisTestStore struct{ block *types.Block }

func (s *genesisTestStore) EnsureInitialGenesis(_ context.Context, b *types.Block) error {
	s.block = b
	return nil
}

func TestInitialGenesisRequiresActualEmptyBlockZero(t *testing.T) {
	zero := (*hexutil.Big)(big.NewInt(0))
	b := &rpc.RawBlock{Number: zero, Hash: common.HexToHash("0x" + strings.Repeat("ab", 32)), Timestamp: 10, GasLimit: 30000000}
	s := &genesisTestStore{}
	require.NoError(t, initializeGenesis(context.Background(), s, genesisTestNode{b}))
	require.Equal(t, b.Hash.Hex(), s.block.Hash)
	require.EqualValues(t, 10, s.block.Timestamp)
	require.EqualValues(t, 30000000, s.block.GasLimit)
	for _, invalid := range []*rpc.RawBlock{nil, {}, {Number: (*hexutil.Big)(big.NewInt(1))}, {Number: (*hexutil.Big)(new(big.Int).Lsh(big.NewInt(1), 64))}, {Number: zero, Transactions: []rpc.RawTransaction{{}}}} {
		s.block = nil
		require.Error(t, initializeGenesis(context.Background(), s, genesisTestNode{invalid}))
		require.Nil(t, s.block)
	}
}

func (n *identityTestNode) ChainID(context.Context) (*big.Int, error) { return n.chain, n.err }
func (n *identityTestNode) RawBlockHash(_ context.Context, block uint64) (string, error) {
	n.genesisBlock = block
	return n.hash, n.err
}

type identityTestStore struct {
	calls   int
	chain   string
	genesis []byte
	err     error
}

func (s *identityTestStore) EnsureDatasetIdentity(_ context.Context, chain string, genesis []byte) error {
	s.calls++
	s.chain, s.genesis = chain, genesis
	return s.err
}

func TestDatasetIdentityComesFromConfiguredNode(t *testing.T) {
	s := &identityTestStore{}
	n := &identityTestNode{chain: big.NewInt(31337), hash: "0x" + strings.Repeat("ab", 32), genesisBlock: 99}
	require.NoError(t, initializeDatasetIdentity(context.Background(), s, n))
	require.Equal(t, uint64(0), n.genesisBlock)
	require.Equal(t, "31337", s.chain)
	require.Len(t, s.genesis, 32)
	require.Equal(t, byte(0xab), s.genesis[0])
	for _, node := range []*identityTestNode{
		{chain: nil}, {chain: big.NewInt(-1)}, {chain: big.NewInt(1), hash: "not-a-hash"},
		{chain: big.NewInt(1), hash: "0xab"}, {err: errors.New("node unavailable")},
	} {
		s.calls = 0
		require.Error(t, initializeDatasetIdentity(context.Background(), s, node))
		require.Zero(t, s.calls, "invalid node evidence must not initialize the source")
	}
	s.err = errors.New("wrong existing chain")
	require.ErrorIs(t, initializeDatasetIdentity(context.Background(), s, n), s.err)
}

// flakyIdentityNode answers the identity and genesis lookups after failing the
// first `failures` chain-ID calls, as a node that is still starting does.
type flakyIdentityNode struct {
	failures, calls int
	genesis         *rpc.RawBlock
}

func (n *flakyIdentityNode) ChainID(context.Context) (*big.Int, error) {
	n.calls++
	if n.calls <= n.failures {
		return nil, errors.New("dial tcp: connection refused")
	}
	return big.NewInt(31337), nil
}
func (n *flakyIdentityNode) RawBlockHash(context.Context, uint64) (string, error) {
	return "0x" + strings.Repeat("ab", 32), nil
}
func (n *flakyIdentityNode) RawBlockByNumber(context.Context, uint64) (*rpc.RawBlock, error) {
	return n.genesis, nil
}

type identityGenesisTestStore struct {
	identityTestStore
	genesisErr   error
	genesisCalls int
}

func (s *identityGenesisTestStore) EnsureInitialGenesis(context.Context, *types.Block) error {
	s.genesisCalls++
	return s.genesisErr
}

// Unavailable identity data (the node not answering yet) is retried in the
// background while v2 reads stay unavailable and the process keeps running;
// only a verified mismatch with the indexed dataset stops it.
func TestDatasetIdentityRetriesUnavailableDataAndStopsOnlyOnMismatch(t *testing.T) {
	genesis := &rpc.RawBlock{Number: (*hexutil.Big)(big.NewInt(0)), Hash: common.HexToHash("0x" + strings.Repeat("ab", 32))}
	run := func(ctx context.Context, s *identityGenesisTestStore, n *flakyIdentityNode, startBlock uint64) (ready bool, failed error) {
		establishDatasetIdentity(ctx, s, n, startBlock, func() { ready = true }, func(_ string, err error) { failed = err }, time.Second, time.Millisecond)
		return ready, failed
	}

	// Two failed attempts, then the node answers: ready, never stopped.
	s, n := &identityGenesisTestStore{}, &flakyIdentityNode{failures: 2, genesis: genesis}
	ready, failed := run(context.Background(), s, n, 100)
	require.True(t, ready)
	require.NoError(t, failed)
	require.Equal(t, 3, n.calls)
	require.Equal(t, 1, s.calls)
	require.Zero(t, s.genesisCalls, "START_BLOCK > 0 needs no genesis")

	// Full history also records genesis once the node answers.
	s, n = &identityGenesisTestStore{}, &flakyIdentityNode{failures: 1, genesis: genesis}
	ready, failed = run(context.Background(), s, n, 0)
	require.True(t, ready)
	require.NoError(t, failed)
	require.Equal(t, 1, s.genesisCalls)

	// A verified chain mismatch stops at once, with no retry.
	s, n = &identityGenesisTestStore{identityTestStore: identityTestStore{err: db.ErrDatasetIdentity}}, &flakyIdentityNode{genesis: genesis}
	ready, failed = run(context.Background(), s, n, 100)
	require.False(t, ready)
	require.ErrorIs(t, failed, db.ErrDatasetIdentity)
	require.Equal(t, 1, s.calls)

	// So does a verified genesis mismatch.
	s, n = &identityGenesisTestStore{genesisErr: db.ErrDatasetIdentity}, &flakyIdentityNode{genesis: genesis}
	ready, failed = run(context.Background(), s, n, 0)
	require.False(t, ready)
	require.ErrorIs(t, failed, db.ErrDatasetIdentity)

	// A shutdown while the node is still unavailable ends the retries quietly.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	s, n = &identityGenesisTestStore{}, &flakyIdentityNode{failures: 1 << 30, genesis: genesis}
	ready, failed = run(ctx, s, n, 100)
	require.False(t, ready)
	require.NoError(t, failed)
	require.Greater(t, n.calls, 1, "unavailable data is retried")
}
