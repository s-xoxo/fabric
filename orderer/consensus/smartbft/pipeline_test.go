/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package smartbft_test

import (
	"encoding/hex"
	"sync/atomic"
	"testing"

	"github.com/hyperledger/SmartBFT/pkg/types"
	"github.com/hyperledger/SmartBFT/smartbftprotos"
	"github.com/hyperledger/fabric-lib-go/common/flogging"
	"github.com/hyperledger/fabric-protos-go-apiv2/msp"
	"github.com/hyperledger/fabric/orderer/consensus/smartbft"
	"github.com/hyperledger/fabric/orderer/consensus/smartbft/mocks"
	"github.com/hyperledger/fabric/protoutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// headerHashOf returns the hash of the header of the block a proposal carries.
func headerHashOf(t *testing.T, proposal types.Proposal) []byte {
	block, err := smartbft.ProposalToBlock(proposal)
	require.NoError(t, err)
	return protoutil.BlockHeaderHash(block.GetHeader())
}

func newPipelineAssembler(verificationSeq uint64) *smartbft.Assembler {
	assembler := &smartbft.Assembler{
		VerificationSeq: func() uint64 {
			return verificationSeq
		},
		Logger:        flogging.MustGetLogger("test"),
		RuntimeConfig: &atomic.Value{},
	}
	assembler.RuntimeConfig.Store(smartbft.RuntimeConfig{
		LastBlock:       makeNonConfigBlock(19, 10),
		LastConfigBlock: makeConfigBlock(10),
	})
	return assembler
}

func TestAssembleProposalAfter(t *testing.T) {
	md := []byte("metadata")
	assembler := newPipelineAssembler(10)

	// The ledger ends at block 19, and the last config block is block 10.
	p20 := assembler.AssembleProposal(md, [][]byte{nonConfigTx})

	// A block in flight is followed by the next number, and points to it and to the same last config block.
	p21 := assembler.AssembleProposalAfter(md, [][]byte{nonConfigTx, nonConfigTx}, p20)
	require.Equal(t, proposalFromRequests(10, 21, 10, headerHashOf(t, p20), md, nonConfigTx, nonConfigTx), p21)

	// A config block points to itself as the last config block, and so does the block after it.
	p22 := assembler.AssembleProposalAfter(md, [][]byte{configTx, nonConfigTx}, p21)
	require.Equal(t, proposalFromRequests(10, 22, 22, headerHashOf(t, p21), md, configTx), p22)

	p23 := assembler.AssembleProposalAfter(md, [][]byte{nonConfigTx}, p22)
	require.Equal(t, proposalFromRequests(10, 23, 22, headerHashOf(t, p22), md, nonConfigTx), p23)

	// The ledger did not move, so a proposal that follows it is still block 20.
	require.Equal(t, p20, assembler.AssembleProposal(md, [][]byte{nonConfigTx}))

	require.Panics(t, func() {
		assembler.AssembleProposalAfter(md, [][]byte{nonConfigTx}, types.Proposal{Header: []byte{1, 2, 3}})
	})
}

func TestIsBarrier(t *testing.T) {
	md := []byte("metadata")
	assembler := newPipelineAssembler(10)
	v := &smartbft.Verifier{}

	require.False(t, v.IsBarrier(assembler.AssembleProposal(md, [][]byte{nonConfigTx})))
	require.True(t, v.IsBarrier(assembler.AssembleProposal(md, [][]byte{configTx})))
	require.False(t, v.IsBarrier(types.Proposal{Header: []byte{1, 2, 3}}))
}

func TestVerifyProposalAfter(t *testing.T) {
	logger := flogging.MustGetLogger("test")
	lastBlock := makeNonConfigBlock(19, 10)

	sequencer := &mocks.Sequencer{}
	sequencer.On("Sequence").Return(uint64(12))

	ac := &mocks.AccessController{}
	ac.On("Evaluate", mock.Anything).Return(nil)

	runtimeConfig := &atomic.Value{}
	runtimeConfig.Store(smartbft.RuntimeConfig{
		LastCommittedBlockHash: hex.EncodeToString(protoutil.BlockHeaderHash(lastBlock.GetHeader())),
		LastBlock:              lastBlock,
		LastConfigBlock:        makeConfigBlock(10),
	})

	v := &smartbft.Verifier{
		Channel:               "test-chain",
		RuntimeConfig:         runtimeConfig,
		Logger:                logger,
		VerificationSequencer: sequencer,
		AccessController:      ac,
		ConsenterVerifier:     &mocks.ConsenterVerifier{},
		ReqInspector: &smartbft.RequestInspector{
			ValidateIdentityStructure: func(_ *msp.SerializedIdentity) error {
				return nil
			},
			Logger: logger,
		},
	}

	md := protoutil.MarshalOrPanic(&smartbftprotos.ViewMetadata{LatestSequence: 1, ViewId: 2})
	assembler := newPipelineAssembler(12)

	p20 := assembler.AssembleProposal(md, [][]byte{nonConfigTx})
	p21 := assembler.AssembleProposalAfter(md, [][]byte{nonConfigTx}, p20)
	p22 := assembler.AssembleProposalAfter(md, [][]byte{configTx}, p21)
	p23 := assembler.AssembleProposalAfter(md, [][]byte{nonConfigTx}, p22)

	t.Run("a block that follows the ledger", func(t *testing.T) {
		reqInfo, err := v.VerifyProposal(p20)
		require.NoError(t, err)
		require.Len(t, reqInfo, 1)
	})

	t.Run("a block that follows a block in flight", func(t *testing.T) {
		// Against the ledger it does not verify: its previous block is not there yet.
		_, err := v.VerifyProposal(p21)
		require.ErrorContains(t, err, "previous header hash is")

		reqInfo, err := v.VerifyProposalAfter(p21, p20)
		require.NoError(t, err)
		require.Len(t, reqInfo, 1)
	})

	t.Run("a block that follows a config block in flight", func(t *testing.T) {
		reqInfo, err := v.VerifyProposalAfter(p23, p22)
		require.NoError(t, err)
		require.Len(t, reqInfo, 1)

		// The last config block of the ledger is not the one the block has to point to.
		stale := proposalFromRequests(12, 23, 10, headerHashOf(t, p22), md, nonConfigTx)
		_, err = v.VerifyProposalAfter(stale, p22)
		require.EqualError(t, err, "last config in block orderer metadata points to 10 but our persisted last config is 22")
	})

	t.Run("wrong block number", func(t *testing.T) {
		_, err := v.VerifyProposalAfter(p21, p21)
		require.EqualError(t, err, "block number is 21 but expected 22")

		skipped := proposalFromRequests(12, 22, 10, headerHashOf(t, p20), md, nonConfigTx)
		_, err = v.VerifyProposalAfter(skipped, p20)
		require.EqualError(t, err, "block number is 22 but expected 21")
	})

	t.Run("wrong previous hash", func(t *testing.T) {
		other := assembler.AssembleProposal(md, [][]byte{nonConfigTx, nonConfigTx})
		_, err := v.VerifyProposalAfter(p21, other)
		require.ErrorContains(t, err, "previous header hash is")
	})

	t.Run("wrong verification sequence", func(t *testing.T) {
		old := newPipelineAssembler(11).AssembleProposalAfter(md, [][]byte{nonConfigTx}, p20)
		_, err := v.VerifyProposalAfter(old, p20)
		require.EqualError(t, err, "expected verification sequence 12, but proposal has 11")
	})

	t.Run("bad previous proposal", func(t *testing.T) {
		_, err := v.VerifyProposalAfter(p21, types.Proposal{Header: []byte{1, 2, 3}})
		require.ErrorContains(t, err, "bad previous proposal")
	})
}

func TestPipelineConfigApply(t *testing.T) {
	logger := flogging.MustGetLogger("test")

	config := types.DefaultConfig
	config.SelfID = 1
	config.LeaderRotation = false
	config.DecisionsPerLeader = 0
	require.NoError(t, config.Validate())

	t.Run("unset options change nothing", func(t *testing.T) {
		require.Equal(t, config, smartbft.PipelineConfig{}.Apply(config, logger))
		require.Equal(t, config, smartbft.PipelineConfig{PipelineDepthMax: 1}.Apply(config, logger))
	})

	t.Run("valid options are applied", func(t *testing.T) {
		applied := smartbft.PipelineConfig{PipelineDepthMax: 4, AdaptiveBatch: true, AdaptiveDepth: true}.Apply(config, logger)
		require.Equal(t, uint64(4), applied.PipelineDepthMax)
		require.True(t, applied.AdaptiveBatch)
		require.True(t, applied.AdaptiveDepth)

		applied.PipelineDepthMax = config.PipelineDepthMax
		applied.AdaptiveBatch = config.AdaptiveBatch
		applied.AdaptiveDepth = config.AdaptiveDepth
		require.Equal(t, config, applied)
	})

	t.Run("options the channel configuration does not allow are ignored", func(t *testing.T) {
		rotating := types.DefaultConfig
		rotating.SelfID = 1
		require.Equal(t, rotating, smartbft.PipelineConfig{PipelineDepthMax: 4}.Apply(rotating, logger))

		tooDeep := config.RequestPoolSize/config.RequestBatchMaxCount + 1
		require.Equal(t, config, smartbft.PipelineConfig{PipelineDepthMax: tooDeep}.Apply(config, logger))
	})
}
