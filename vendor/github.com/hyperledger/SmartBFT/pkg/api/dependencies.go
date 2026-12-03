// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package api

import (
	bft "github.com/hyperledger/SmartBFT/pkg/types"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
)

// Application delivers the consented proposal and corresponding signatures.
type Application interface {
	// Deliver delivers the given proposal and signatures.
	// After the call returns we assume that this proposal is stored in persistent memory.
	// It returns whether this proposal was a reconfiguration and the current config.
	Deliver(proposal bft.Proposal, signature []bft.Signature) bft.Reconfig
}

// Comm enables the communications between the nodes.
type Comm interface {
	// SendConsensus sends the consensus protocol related message m to the node with id targetID.
	SendConsensus(targetID uint64, m *protos.Message)
	// SendTransaction sends the given client's request to the node with id targetID.
	SendTransaction(targetID uint64, request []byte)
	// Nodes returns a set of ids of participating nodes.
	// In case you need to change or keep this slice, create a copy.
	Nodes() []uint64
}

// Assembler creates proposals.
type Assembler interface {
	// AssembleProposal creates a proposal which includes
	// the given requests (when permitting) and metadata.
	AssembleProposal(metadata []byte, requests [][]byte) bft.Proposal
}

// WriteAheadLog is write ahead log.
type WriteAheadLog interface {
	// Append appends a data item to the end of the WAL
	// and indicate whether this entry is a truncation point.
	Append(entry []byte, truncateTo bool) error
}

// Signer signs on the given data.
type Signer interface {
	// Sign signs on the given data and returns the signature.
	Sign([]byte) []byte
	// SignProposal signs on the given proposal and returns a composite Signature.
	SignProposal(proposal bft.Proposal, auxiliaryInput []byte) *bft.Signature
}

// Verifier validates data and verifies signatures.
type Verifier interface {
	// VerifyProposal verifies the given proposal and returns the included requests' info.
	VerifyProposal(proposal bft.Proposal) ([]bft.RequestInfo, error)
	// VerifyRequest verifies the given request and returns its info.
	VerifyRequest(val []byte) (bft.RequestInfo, error)
	// VerifyConsenterSig verifies the signature for the given proposal.
	// It returns the auxiliary data in the signature.
	VerifyConsenterSig(signature bft.Signature, prop bft.Proposal) ([]byte, error)
	// VerifySignature verifies the signature.
	VerifySignature(signature bft.Signature) error
	// VerificationSequence returns the current verification sequence.
	VerificationSequence() uint64
	// RequestsFromProposal returns from the given proposal the included requests' info
	RequestsFromProposal(proposal bft.Proposal) []bft.RequestInfo
	// AuxiliaryData extracts the auxiliary data from a signature's message
	AuxiliaryData([]byte) []byte
}

// MembershipNotifier notifies if there was a membership change in the last proposal.
type MembershipNotifier interface {
	// MembershipChange returns true if there was a membership change in the last proposal.
	MembershipChange() bool
}

// PipelineBarrier tells which proposals must be decided alone when the pipeline depth is above one
// (Configuration.PipelineDepthMax). It is optional: without it, or with a depth of one, no proposal is a barrier.
type PipelineBarrier interface {
	// IsBarrier returns true if delivering the proposal changes how the proposals after it are assembled or
	// verified, as a proposal that carries a reconfiguration or advances the verification sequence does.
	// A node processes such a proposal only once every proposal before it was delivered, and processes
	// nothing after it until it is delivered; a leader proposes nothing after it until then.
	// The answer must depend on the proposal alone, so that every node gives the same one, and the
	// method is called from several goroutines.
	IsBarrier(proposal bft.Proposal) bool
}

// PipelineAssembler is an optional extension of the Assembler for a pipeline depth above one
// (Configuration.PipelineDepthMax). With such a depth the leader assembles a proposal while the proposals
// before it are still in flight, so an assembler that derives a proposal from the last delivered one, as one
// that chains each proposal to its predecessor does, would derive it from a stale one. An Assembler that
// implements this interface is given the proposal that precedes the one it assembles instead.
type PipelineAssembler interface {
	// AssembleProposalAfter creates a proposal as AssembleProposal does, to be decided right after prev,
	// which this node proposed in the current view, or carried into it, and may not have delivered yet.
	// It is called instead of AssembleProposal whenever the current view has such a proposal, delivered or
	// not; with a depth of one it is never called.
	AssembleProposalAfter(metadata []byte, requests [][]byte, prev bft.Proposal) bft.Proposal
}

// PipelineVerifier is the Verifier's counterpart of PipelineAssembler, and optional in the same way.
type PipelineVerifier interface {
	// VerifyProposalAfter verifies a proposal as VerifyProposal does, as the one to be decided right after
	// prev, which this node verified in the current view and has not delivered yet. It is called instead of
	// VerifyProposal for every proposal but the lowest undelivered one, whose predecessor was delivered;
	// with a depth of one it is never called.
	VerifyProposalAfter(proposal, prev bft.Proposal) ([]bft.RequestInfo, error)
}

// RequestInspector extracts info (i.e. request id and client id) from a given request.
type RequestInspector interface {
	// RequestID returns info about the given request.
	RequestID(req []byte) bft.RequestInfo
}

// Synchronizer reaches the cluster nodes and fetches blocks in order to sync the replica's state.
type Synchronizer interface {
	// Sync blocks indefinitely until the replica's state is synchronized to the latest decision,
	// and returns it with info about reconfiguration.
	Sync() bft.SyncResponse
}

// Logger defines the contract for logging.
type Logger interface {
	Debugf(template string, args ...any)
	Infof(template string, args ...any)
	Errorf(template string, args ...any)
	Warnf(template string, args ...any)
	Panicf(template string, args ...any)
}
