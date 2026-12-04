// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/api"
	"github.com/hyperledger/SmartBFT/pkg/types"
	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
	"google.golang.org/protobuf/proto"
)

// Decider delivers the proposal with signatures to the application
type Decider interface {
	Decide(proposal types.Proposal, signatures []types.Signature, requests []types.RequestInfo)
}

// FailureDetector initiates a view change when there is a complaint
type FailureDetector interface {
	Complain(viewNum uint64, stopView bool)
}

// Batcher batches requests to eventually become a new proposal
type Batcher interface {
	NextBatch() [][]byte
	Close()
	Closed() bool
	Reset()
	// SetBatchParams replaces the parameters the next NextBatch call reads.
	SetBatchParams(BatchParams)
	// BatchParams returns the parameters the next NextBatch call will read.
	BatchParams() BatchParams
}

// RequestPool is a pool of client's requests
type RequestPool interface {
	Prune(predicate func([]byte) error)
	Submit(request []byte) error
	Size() int
	NextRequests(maxCount int, maxSizeBytes uint64, check bool) (batch [][]byte, full bool)
	// Reserve marks requests that are part of a proposal in flight, so that NextRequests skips them.
	Reserve(requests []types.RequestInfo)
	// UnreserveAll releases every reservation; a view that starts calls it.
	UnreserveAll()
	RemoveRequest(request types.RequestInfo) error
	StopTimers()
	RestartTimers()
	Close()
}

// LeaderMonitor monitors the heartbeat from the current leader
type LeaderMonitor interface {
	ChangeRole(role Role, view uint64, leaderID uint64)
	ProcessMsg(sender uint64, msg *protos.Message)
	InjectArtificialHeartbeat(sender uint64, msg *protos.Message)
	HeartbeatWasSent()
	Close()
	StopLeaderSendMsg()
}

// Proposer proposes a new proposal to be agreed on
type Proposer interface {
	Propose(proposal types.Proposal)
	Start()
	Abort()
	Stopped() bool
	AbortChan() <-chan struct{}
	GetLeaderID() uint64
	GetMetadata() []byte
	HandleMessage(sender uint64, m *protos.Message)
	PipelineView
}

// PipelineView is what the controller asks a view about its pipeline
type PipelineView interface {
	// RestoredCount is how many proposals in flight the view started with (restored from the WAL, or
	// carried over by a view change); they occupy that many places of the pipeline.
	RestoredCount() uint64
	// BarrierRestored tells whether one of those proposals is a barrier (api.PipelineBarrier).
	BarrierRestored() bool
	// LastProposal is the last proposal of the view: the last one proposed in it, or before any the highest
	// of the proposals in flight it started with. nil if it has none.
	LastProposal() *types.Proposal
	// FollowerLag is how far the followers that can still catch up lag behind the leader of the view, in
	// delivered sequences, not counting the f furthest behind; zero unless the view tracks it
	// (Configuration.AdaptiveDepth).
	FollowerLag() uint64
}

// ProposerBuilder builds a new Proposer
type ProposerBuilder interface {
	NewProposer(leader, proposalSequence, viewNum, decisionsInView uint64, quorumSize int) (Proposer, Phase)
}

// Controller controls the entire flow of the consensus
type Controller struct {
	api.Comm
	// configuration
	ID                 uint64
	N                  uint64
	NodesList          []uint64
	LeaderRotation     bool
	DecisionsPerLeader uint64
	// PipelineDepth is the number of proposals this node may have in flight when it leads, W (0 = 1): the
	// capacity of the leader token channel. The view enforces the same bound on what it accepts.
	PipelineDepth uint64
	// Barrier tells which proposals are barriers (api.PipelineBarrier): with a depth above one the leader
	// proposes nothing after a barrier until it is delivered. nil means no proposal is a barrier.
	Barrier api.PipelineBarrier
	// Backlog keeps the pre-prepares and votes this node receives as a follower outside the view, for the
	// view that starts after a synchronization (MessageBacklog); nil with a depth of one.
	Backlog     *MessageBacklog
	RequestPool RequestPool
	Batcher     Batcher
	// BatchTuner adjusts the Batcher's parameters from what the leader observes (AdaptiveBatch).
	// nil (the default) leaves the batch parameters unchanged.
	BatchTuner       *BatchTuner
	LeaderMonitor    LeaderMonitor
	Verifier         api.Verifier
	Logger           api.Logger
	Assembler        api.Assembler
	Application      api.Application
	Deliver          api.Application
	FailureDetector  FailureDetector
	Synchronizer     api.Synchronizer
	Signer           api.Signer
	RequestInspector api.RequestInspector
	WAL              api.WriteAheadLog
	ProposerBuilder  ProposerBuilder
	Checkpoint       *types.Checkpoint
	ViewChanger      *ViewChanger
	Collector        *StateCollector
	State            State
	InFlight         *InFlightData
	MetricsView      *api.MetricsView
	quorum           int

	currView Proposer

	currViewLock   sync.RWMutex
	currViewNumber uint64

	currDecisionsInViewLock sync.RWMutex
	currDecisionsInView     uint64

	viewChange    chan viewInfo
	abortViewChan chan uint64

	stopOnce sync.Once
	stopChan chan struct{}

	syncChan     chan struct{}
	decisionChan chan decision
	// leaderToken holds one token per proposal the leader may still put in flight (capacity PipelineDepth).
	// A token carries the view it was issued for, so that a proposal is never made to a later view with a
	// token of an earlier one: the view is the generation the token belongs to (R7).
	leaderToken chan Proposer
	// barrierView is the view in which this leader has a barrier in flight, nil when it has none. The tokens
	// the proposer takes meanwhile are parked (counted in parkedTokens) and issued again when the barrier is
	// delivered, so that len(tokens) + in flight + parked == W. The view makes a mark that outlived its view
	// harmless: tokens and decisions of another view do not match it, and startView clears it.
	barrierLock  sync.Mutex
	barrierView  Proposer
	parkedTokens uint64
	// DepthGovernor lowers the number of proposals in flight while a follower lags (AdaptiveDepth); nil
	// keeps it at the pipeline depth. The tokens it holds back are counted in withheldTokens, so that
	// len(tokens) + in flight + parked + withheld == W. Both are used by the controller's goroutine only.
	DepthGovernor  *DepthGovernor
	withheldTokens uint64

	verificationSequence atomic.Uint64

	controllerDone sync.WaitGroup

	ViewSequences *atomic.Value

	StartedWG *sync.WaitGroup
	syncLock  sync.Mutex
}

func (c *Controller) blacklist() []uint64 {
	prop, _ := c.Checkpoint.Get()
	md := &protos.ViewMetadata{}
	if err := proto.Unmarshal(prop.GetMetadata(), md); err != nil {
		c.Logger.Panicf("Failed unmarshalling metadata: %v", err)
	}

	return md.GetBlackList()
}

func (c *Controller) latestSeq() uint64 {
	prop, _ := c.Checkpoint.Get()
	md := &protos.ViewMetadata{}
	if err := proto.Unmarshal(prop.GetMetadata(), md); err != nil {
		c.Logger.Panicf("Failed unmarshalling metadata: %v", err)
	}

	return md.GetLatestSequence()
}

func (c *Controller) currentViewStopped() bool {
	c.currViewLock.RLock()
	view := c.currView
	c.currViewLock.RUnlock()

	return view.Stopped()
}

func (c *Controller) currentViewLeader() uint64 {
	c.currViewLock.RLock()
	view := c.currView
	c.currViewLock.RUnlock()

	return view.GetLeaderID()
}

func (c *Controller) getCurrentViewNumber() uint64 {
	c.currViewLock.RLock()
	defer c.currViewLock.RUnlock()

	return c.currViewNumber
}

func (c *Controller) setCurrentViewNumber(viewNumber uint64) {
	c.currViewLock.Lock()
	defer c.currViewLock.Unlock()

	c.currViewNumber = viewNumber
}

func (c *Controller) getCurrentDecisionsInView() uint64 {
	c.currDecisionsInViewLock.RLock()
	defer c.currDecisionsInViewLock.RUnlock()

	return c.currDecisionsInView
}

func (c *Controller) incrementCurrentDecisionsInView() {
	c.currDecisionsInViewLock.Lock()
	defer c.currDecisionsInViewLock.Unlock()

	c.currDecisionsInView++
}

func (c *Controller) setCurrentDecisionsInView(decisions uint64) {
	c.currDecisionsInViewLock.Lock()
	defer c.currDecisionsInViewLock.Unlock()

	c.currDecisionsInView = decisions
}

// thread safe
func (c *Controller) iAmTheLeader() (bool, uint64) {
	leader := c.leaderID()
	return leader == c.ID, leader
}

// thread safe
func (c *Controller) leaderID() uint64 {
	return getLeaderID(c.getCurrentViewNumber(), c.N, c.NodesList, c.LeaderRotation, c.getCurrentDecisionsInView(), c.DecisionsPerLeader, c.blacklist())
}

func (c *Controller) GetLeaderID() uint64 {
	return c.leaderID()
}

// HandleRequest handles a request from the client
func (c *Controller) HandleRequest(sender uint64, req []byte) {
	iAm, leaderID := c.iAmTheLeader()
	if !iAm {
		c.Logger.Warnf("Got request from %d but the leader is %d, dropping request", sender, leaderID)
		return
	}
	reqInfo, err := c.Verifier.VerifyRequest(req)
	if err != nil {
		c.Logger.Warnf("Got bad request from %d: %v", sender, err)
		return
	}
	c.Logger.Debugf("Got request from %d", sender)
	c.addRequest(reqInfo, req)
}

// SubmitRequest submits a request to go through consensus.
func (c *Controller) SubmitRequest(request []byte) error {
	info := c.RequestInspector.RequestID(request)
	return c.addRequest(info, request)
}

func (c *Controller) addRequest(info types.RequestInfo, request []byte) error {
	err := c.RequestPool.Submit(request)
	if err != nil {
		c.Logger.Infof("Request %s was not submitted, error: %s", info, err)
		return err
	}

	c.Logger.Debugf("Request %s was submitted", info)

	return nil
}

// OnRequestTimeout is called when request-timeout expires and forwards the request to leader.
// Called by the request-pool timeout goroutine. Upon return, the leader-forward timeout is started.
func (c *Controller) OnRequestTimeout(request []byte, info types.RequestInfo) {
	iAm, leaderID := c.iAmTheLeader()
	if iAm {
		c.Logger.Infof("Request %s timeout expired, this node is the leader, nothing to do", info)
		return
	}

	c.Logger.Infof("Request %s timeout expired, forwarding request to leader: %d", info, leaderID)
	c.SendTransaction(leaderID, request)
}

// OnLeaderFwdRequestTimeout is called when the leader-forward timeout expires, and complains about the leader.
// Called by the request-pool timeout goroutine. Upon return, the auto-remove timeout is started.
func (c *Controller) OnLeaderFwdRequestTimeout(request []byte, info types.RequestInfo) {
	iAm, leaderID := c.iAmTheLeader()
	if iAm {
		c.Logger.Infof("Request %s leader-forwarding timeout expired, this node is the leader, stop send heartbeat message", info)
		c.LeaderMonitor.StopLeaderSendMsg()
		return
	}

	c.Logger.Warnf("Request %s leader-forwarding timeout expired, complaining about leader: %d", info, leaderID)
	c.FailureDetector.Complain(c.getCurrentViewNumber(), true)
}

// OnAutoRemoveTimeout is called when the auto-remove timeout expires.
// Called by the request-pool timeout goroutine.
func (c *Controller) OnAutoRemoveTimeout(requestInfo types.RequestInfo) {
	c.Logger.Debugf("Request %s auto-remove timeout expired, removed from the request pool", requestInfo)
}

// OnHeartbeatTimeout is called when the heartbeat timeout expires.
// Called by the HeartbeatMonitor goroutine.
func (c *Controller) OnHeartbeatTimeout(view uint64, leaderID uint64) {
	c.Logger.Debugf("Heartbeat timeout expired, reported-view: %d, reported-leader: %d", view, leaderID)

	iAm, currentLeaderID := c.iAmTheLeader()
	if iAm {
		c.Logger.Debugf("Heartbeat timeout expired, this node is the leader, nothing to do; current-view: %d, current-leader: %d",
			c.getCurrentViewNumber(), currentLeaderID)
		return
	}

	if leaderID != currentLeaderID {
		c.Logger.Warnf("Heartbeat timeout expired, but current leader: %d, differs from reported leader: %d; ignoring", currentLeaderID, leaderID)
		return
	}

	c.Logger.Warnf("Heartbeat timeout expired, complaining about leader: %d", leaderID)
	c.FailureDetector.Complain(c.getCurrentViewNumber(), true)
}

// ProcessMessages dispatches the incoming message to the required component
func (c *Controller) ProcessMessages(sender uint64, m *protos.Message) {
	c.Logger.Debugf("%d got message from %d: %s", c.ID, sender, MsgToString(m))
	switch m.GetContent().(type) {
	case *protos.Message_PrePrepare, *protos.Message_Prepare, *protos.Message_Commit:
		c.currViewLock.RLock()
		view := c.currView
		c.currViewLock.RUnlock()
		if c.Backlog != nil { // before the view gets the message, so that what the view drops is held
			if leader := c.leaderID(); leader != c.ID {
				c.Backlog.Add(c.getCurrentViewNumber(), leader, sender, m)
			}
		}
		view.HandleMessage(sender, m)
		c.ViewChanger.HandleViewMessage(sender, m)
		if sender == c.leaderID() {
			c.LeaderMonitor.InjectArtificialHeartbeat(sender, c.convertViewMessageToHeartbeat(m))
		}
	case *protos.Message_ViewChange, *protos.Message_ViewData, *protos.Message_NewView:
		c.ViewChanger.HandleMessage(sender, m)
	case *protos.Message_HeartBeat, *protos.Message_HeartBeatResponse:
		c.LeaderMonitor.ProcessMsg(sender, m)
	case *protos.Message_StateTransferRequest:
		c.respondToStateTransferRequest(sender)
	case *protos.Message_StateTransferResponse:
		c.Collector.HandleMessage(sender, m)
	default:
		c.Logger.Warnf("Unexpected message type, ignoring")
	}
}

func (c *Controller) respondToStateTransferRequest(sender uint64) {
	vs := c.ViewSequences.Load()
	if vs == nil {
		c.Logger.Panicf("ViewSequences is nil")
	}
	msg := &protos.Message{
		Content: &protos.Message_StateTransferResponse{
			StateTransferResponse: &protos.StateTransferResponse{
				ViewNum:  c.getCurrentViewNumber(),
				Sequence: vs.(ViewSequence).ProposalSeq,
			},
		},
	}
	c.SendConsensus(sender, msg)
}

func (c *Controller) convertViewMessageToHeartbeat(m *protos.Message) *protos.Message {
	view := viewNumber(m)
	seq := proposalSequence(m)
	return &protos.Message{
		Content: &protos.Message_HeartBeat{
			HeartBeat: &protos.HeartBeat{
				View: view,
				Seq:  seq,
			},
		},
	}
}

func (c *Controller) startView(proposalSequence uint64) {
	view, initPhase := c.ProposerBuilder.NewProposer(c.leaderID(), proposalSequence, c.currViewNumber, c.currDecisionsInView, c.quorum)

	c.currViewLock.Lock()
	c.currView = view
	c.currView.Start()
	c.currViewLock.Unlock()

	// Reservations belong to the view that proposed the requests; the requests of proposals the previous
	// view did not deliver are proposed again by this one.
	c.RequestPool.UnreserveAll()
	c.clearBarrier()
	if c.DepthGovernor != nil {
		// A view starts at the pipeline depth: the tokens withheld from the previous one are gone with it.
		c.DepthGovernor.Reset()
		c.withheldTokens = 0
	}

	role := Follower
	leader, _ := c.iAmTheLeader()
	if leader {
		if c.BatchTuner != nil {
			// A new view starts from the configured batch parameters: the samples gathered so far belong to
			// another leader or to a view that was being changed.
			c.BatchTuner.Reset()
		}
		// R1: one token per proposal the view may have in flight, less the proposals it restored, so that
		// len(tokens) + in flight + restored == W. With a depth of one this is one token when nothing was
		// restored, none otherwise, as before.
		restored := min(view.RestoredCount(), c.depth())
		if restored > 0 && c.depth() > 1 {
			// The proposals the view took over are in flight in it: their requests are not proposed again.
			for _, proposal := range c.InFlight.proposalsFrom(proposalSequence, restored) {
				c.RequestPool.Reserve(c.Verifier.RequestsFromProposal(proposal))
			}
		}
		if tokens := c.depth() - restored; tokens > 0 && c.barrierEnabled() && view.BarrierRestored() {
			// The view restored a barrier in flight: its tokens wait for the delivery of the barrier.
			c.Logger.Debugf("Parking %d leader tokens behind the barrier the view restored", tokens)
			c.parkTokens(view, tokens)
		} else if tokens > 0 {
			c.Logger.Debugf("Acquiring leader token when starting view with phase %s", initPhase.String())
			c.acquireLeaderTokens(view, tokens)
		} else {
			c.Logger.Debugf("Not acquiring leader token when starting view with phase %s", initPhase.String())
		}
		role = Leader
	}
	c.LeaderMonitor.ChangeRole(role, c.currViewNumber, c.leaderID())
	c.Logger.Infof("Starting view with number %d, sequence %d, and decisions %d", c.currViewNumber, proposalSequence, c.currDecisionsInView)
}

// changeView replaces the current view. discardInFlight tells that a view change decided what was in flight:
// the proposals above the sequence the view starts at were discarded by it. A view that starts after a sync
// keeps them, because this node saw nothing decide their fate and may have signed their commits. With a
// depth of one there is nothing above that sequence either way.
func (c *Controller) changeView(newViewNumber uint64, newProposalSequence uint64, newDecisionsInView uint64, discardInFlight bool) {
	latestView := c.getCurrentViewNumber()
	if latestView > newViewNumber {
		c.Logger.Debugf("Got view change to %d but already at %d", newViewNumber, latestView)
		return
	}

	leader := c.currentViewLeader()
	stopped := c.currentViewStopped()

	if !stopped && latestView == newViewNumber && c.leaderID() == leader &&
		c.getCurrentDecisionsInView() == newDecisionsInView {
		c.Logger.Debugf("Got view change to %d but view is already running", newViewNumber)
		return
	}

	if !c.abortView(latestView) {
		return
	}

	c.setCurrentViewNumber(newViewNumber)
	c.setCurrentDecisionsInView(newDecisionsInView)
	if discardInFlight || c.depth() == 1 {
		// D1: the view that starts at newProposalSequence knows nothing above it; whatever the previous view had
		// in flight there was discarded by the view change and must not be reported as in flight again. The
		// entry at the sequence itself stays, as it always did.
		c.InFlight.clearAbove(newProposalSequence)
	}
	if iAm, _ := c.iAmTheLeader(); iAm {
		// Reopen the batcher before the view issues its leader tokens: the proposer takes a token as soon as
		// it is issued, and discards it when the batcher is still closed from the view change.
		c.Batcher.Reset()
	}
	c.Logger.Debugf("Starting view after setting decisions in view to %d", newDecisionsInView)
	c.startView(newProposalSequence)
}

func (c *Controller) abortView(view uint64) bool {
	currView := c.getCurrentViewNumber()
	c.Logger.Debugf("view for abort %d, current view %d", view, currView)

	if view < currView {
		c.Logger.Debugf("Was asked to abort view %d but the current view with number %d", view, currView)
		return false
	}

	// Drain the leader tokens in case we held them,
	// so we won't start proposing after view change (R3).
	c.drainLeaderTokens()

	// Kill current view
	c.Logger.Debugf("Aborting current view with number %d", c.currViewNumber)
	c.currView.Abort()

	return true
}

// Sync initiates a synchronization
func (c *Controller) Sync() {
	if iAmLeader, _ := c.iAmTheLeader(); iAmLeader {
		c.Batcher.Close()
	}
	c.grabSyncToken()
}

// AbortView makes the controller abort the current view
func (c *Controller) AbortView(view uint64) {
	c.Logger.Debugf("AbortView, the current view num is %d", c.getCurrentViewNumber())

	c.Batcher.Close()

	c.abortViewChan <- view
}

// ViewChanged makes the controller abort the current view and start a new one with the given numbers
func (c *Controller) ViewChanged(newViewNumber uint64, newProposalSequence uint64) {
	c.Logger.Debugf("ViewChanged, the new view is %d", newViewNumber)
	amILeader, _ := c.iAmTheLeader()
	if amILeader {
		c.Batcher.Close()
	}
	c.viewChange <- viewInfo{proposalSeq: newProposalSequence, viewNumber: newViewNumber}
}

// proposerLoop proposes a batch for every leader token, to the view the token was issued for.
func (c *Controller) proposerLoop() {
	for {
		var view Proposer
		select {
		case <-c.stopChan:
			return
		case view = <-c.leaderToken:
		}
		c.propose(view)
	}
}

// propose proposes the next batch to the given view with the token that was just taken for it. A token
// of a view that stopped is discarded: the view that starts next issues its own (R7).
func (c *Controller) propose(view Proposer) {
	if c.stopped() || c.Batcher.Closed() || view.Stopped() {
		return
	}
	if c.parkBehindBarrier(view) {
		return // the token is issued again when the barrier in flight is delivered
	}
	nextBatch := c.Batcher.NextBatch()
	if len(nextBatch) == 0 { // no requests in this batch
		if c.BatchTuner != nil {
			c.BatchTuner.OnIdle()
		}
		c.acquireLeaderTokens(view, 1) // try again later (R5)
		return
	}
	if view.Stopped() {
		// The view stopped while the batch was built; its requests stay in the pool for the next view.
		return
	}
	metadata := view.GetMetadata()
	proposal := c.assemble(view, metadata, nextBatch)
	if c.BatchTuner != nil {
		// The parameters NextBatch just used: only this goroutine changes them, right before the token is reacquired.
		// The sequence is what the decision of this proposal is matched by.
		c.BatchTuner.OnBatch(proposalSequenceOf(proposal), nextBatch, c.Batcher.BatchParams())
	}
	if c.depth() > 1 {
		// The requests of a proposal in flight are not batched again until it is delivered or the view ends.
		// Only those the assembler put in the proposal: what it left out of the batch is batched again right
		// away. With a depth of one the next batch is built after the delivery, which removed them.
		c.RequestPool.Reserve(c.Verifier.RequestsFromProposal(proposal))
	}
	if c.isBarrier(proposal) {
		// Marked before the proposal is made, so that its decision finds the mark.
		c.parkTokens(view, 0)
	}
	view.Propose(proposal)
}

// assemble creates the next proposal of the view. With a pipeline depth above one the proposals before it may
// still be in flight, so an assembler that can be told the proposal it follows (api.PipelineAssembler) is
// told the last one of the view; once that one is delivered it is what the assembler would have found itself.
func (c *Controller) assemble(view Proposer, metadata []byte, batch [][]byte) types.Proposal {
	if c.depth() > 1 {
		if assembler, ok := c.Assembler.(api.PipelineAssembler); ok {
			if prev := view.LastProposal(); prev != nil {
				return assembler.AssembleProposalAfter(metadata, batch, *prev)
			}
		}
	}
	return c.Assembler.AssembleProposal(metadata, batch)
}

func (c *Controller) run() {
	// At exit, always make sure to kill current view
	// and wait for it to finish.
	defer func() {
		c.Logger.Infof("Exiting controller run; ID: %d", c.ID)
		c.currView.Abort()
	}()

	for {
		select {
		case d := <-c.decisionChan:
			c.decide(d)
		case newView := <-c.viewChange:
			c.Logger.Debugf("get newView from viewChange")
			c.changeView(newView.viewNumber, newView.proposalSeq, 0, true)
		case view := <-c.abortViewChan:
			c.abortView(view)
		case <-c.stopChan:
			return
		case <-c.syncChan:
			c.Logger.Debugf("get msg from syncChan")
			view, seq, dec := c.sync()
			c.MaybePruneRevokedRequests()
			if view > 0 || seq > 0 {
				c.changeView(view, seq, dec, false)
			} else {
				c.Logger.Debugf("view and seq is zero")
				vs := c.ViewSequences.Load()
				if vs == nil {
					c.Logger.Panicf("ViewSequences is nil")
				}
				c.changeView(c.getCurrentViewNumber(), vs.(ViewSequence).ProposalSeq, c.getCurrentDecisionsInView(), false)
			}
		}
	}
}

func (c *Controller) decide(d decision) {
	c.Logger.Debugf("Delivering to app from Controller decide the last decision proposal")
	reconfig := c.Deliver.Deliver(d.proposal, d.signatures)
	if reconfig.InLatestDecision {
		c.close()
	}
	c.Logger.Debugf("Node %d delivered proposal", c.ID)
	c.removeDeliveredFromPool(d)
	c.forgetStaleInFlight(d.proposal)
	// The delivered proposal is no longer in flight; with a single entry in flight this keeps it (see pruneDelivered).
	c.InFlight.pruneDelivered(proposalSequenceOf(d.proposal))
	close(d.delivered)
	if c.stopped() {
		return
	}

	c.currViewLock.RLock()
	currView := c.currView
	c.currViewLock.RUnlock()

	if d.view != currView {
		// The view that decided was replaced while the decision was waiting to be delivered,
		// and the decisions in the view were set when the current view started,
		// so the decision must not be accounted to the current view.
		c.Logger.Debugf("Node %d delivered a decision from a view that was replaced, skipping view bookkeeping", c.ID)
		c.MaybePruneRevokedRequests()
		return
	}
	c.incrementCurrentDecisionsInView()

	if d.view.Stopped() {
		// The view that decided was aborted but not replaced, so the decision still counts in this view,
		// in case the view is restarted with the same number after a sync.
		// However, rotating the leader would restart the aborted view, and an aborted view cannot propose,
		// so do not rotate and do not acquire the leader token.
		// Whichever view starts next acquires the leader token in startView if this node leads it.
		c.Logger.Debugf("Node %d delivered a decision from a view that was aborted, skipping leader rotation", c.ID)
		c.MaybePruneRevokedRequests()
		return
	}

	md := &protos.ViewMetadata{}
	if err := proto.Unmarshal(d.proposal.Metadata, md); err != nil {
		c.Logger.Panicf("Failed to unmarshal proposal metadata, error: %v", err)
	}

	rotated := false
	if c.checkIfRotate(md.GetBlackList()) {
		c.Logger.Debugf("Restarting view to rotate the leader")
		c.changeView(c.getCurrentViewNumber(), md.GetLatestSequence()+1, c.getCurrentDecisionsInView(), true)
		c.Logger.Debugf("Restarting timers in request pool due to leader rotation")
		c.RequestPool.RestartTimers()
		rotated = true
	}
	c.MaybePruneRevokedRequests()
	if rotated {
		// The view that was just started issued the leader tokens of the new leader (R1), so a decision of the
		// previous view does not return one (R4): with a single token the channel was full and the attempt failed
		// anyway, with several tokens it would exceed the pipeline depth.
		return
	}
	if iAm, _ := c.iAmTheLeader(); iAm {
		if c.BatchTuner != nil {
			// The delivered requests are out of the pool; adjust the parameters the next NextBatch call reads.
			c.BatchTuner.OnDecision(md.GetLatestSequence())
		}
		// R2: the delivered proposal frees one slot of the pipeline; a delivered barrier also frees the
		// tokens that were parked behind it.
		c.acquireLeaderTokens(currView, c.governTokens(currView, 1+c.releaseBarrier(d)))
	}
}

func (c *Controller) checkIfRotate(blacklist []uint64) bool {
	view := c.getCurrentViewNumber()
	decisionsInView := c.getCurrentDecisionsInView()
	c.Logger.Debugf("view(%d) + (decisionsInView(%d) / decisionsPerLeader(%d)), N(%d), blacklist(%v)",
		view, decisionsInView, c.DecisionsPerLeader, c.N, blacklist)
	// called after increment
	currLeader := getLeaderID(view, c.N, c.NodesList, c.LeaderRotation, decisionsInView-1, c.DecisionsPerLeader, blacklist)
	nextLeader := getLeaderID(view, c.N, c.NodesList, c.LeaderRotation, decisionsInView, c.DecisionsPerLeader, blacklist)
	shouldWeRotate := currLeader != nextLeader
	if shouldWeRotate {
		c.Logger.Infof("Rotating leader from %d to %d", currLeader, nextLeader)
	}

	return shouldWeRotate
}

func (c *Controller) sync() (viewNum uint64, seq uint64, decisions uint64) {
	// Block any concurrent sync attempt.
	c.grabSyncToken()
	// At exit, enable sync once more, but ignore
	// all synchronization attempts done while
	// we were syncing.
	defer c.relinquishSyncToken()

	c.syncLock.Lock()
	defer c.syncLock.Unlock()

	syncResponse := c.Synchronizer.Sync()
	if syncResponse.Reconfig.InReplicatedDecisions {
		c.close()
		c.ViewChanger.close()
	}

	// The synchronizer returns a response which includes the latest decision with its proposal metadata.
	// This proposal may be empty (its metadata is empty), meaning the synchronizer is not aware of any decisions made.
	// Otherwise, the latest proposal sequence returned may be higher than our latest sequence, meaning we should
	// update the checkpoint.
	// In other cases we should not update the checkpoint.
	// However, we always must fetch the latest state from other nodes,
	// since the view may have advanced without this node and with no decisions.

	var newViewNum, newProposalSequence, newDecisionsInView uint64

	latestDecision := syncResponse.Latest
	var latestDecisionSeq, latestDecisionViewNum, latestDecisionDecisions uint64
	var latestDecisionMetadata *protos.ViewMetadata
	if len(latestDecision.Proposal.Metadata) == 0 {
		c.Logger.Infof("Synchronizer returned with an empty proposal metadata")
		latestDecisionMetadata = nil
	} else {
		md := &protos.ViewMetadata{}
		if err := proto.Unmarshal(latestDecision.Proposal.Metadata, md); err != nil {
			c.Logger.Panicf("Controller was unable to unmarshal the proposal metadata returned by the Synchronizer")
		}
		latestDecisionSeq = md.GetLatestSequence()
		latestDecisionViewNum = md.GetViewId()
		latestDecisionDecisions = md.GetDecisionsInView()
		latestDecisionMetadata = md
	}

	controllerSequence := c.latestSeq()
	newProposalSequence = controllerSequence + 1

	controllerViewNum := c.currViewNumber
	newViewNum = controllerViewNum

	newDecisionsInView = c.getCurrentDecisionsInView()

	if latestDecisionSeq > controllerSequence {
		c.Logger.Infof("Synchronizer returned with sequence %d while the controller is at sequence %d", latestDecisionSeq, controllerSequence)
		c.Logger.Debugf("Node %d is setting the checkpoint after sync returned with view %d and seq %d", c.ID, latestDecisionViewNum, latestDecisionSeq)
		c.Checkpoint.Set(latestDecision.Proposal, latestDecision.Signatures)
		c.verificationSequence.Store(uint64(latestDecision.Proposal.VerificationSequence))
		newProposalSequence = latestDecisionSeq + 1
		newDecisionsInView = latestDecisionDecisions + 1
	}

	if latestDecisionViewNum > controllerViewNum {
		c.Logger.Infof("Synchronizer returned with view number %d while the controller is at view number %d", latestDecisionViewNum, controllerViewNum)
		newViewNum = latestDecisionViewNum
	}

	response := c.fetchState()
	if response == nil {
		c.Logger.Infof("Fetching state failed")
		if latestDecisionMetadata == nil || latestDecisionViewNum < controllerViewNum {
			// And the synchronizer did not return a new view
			return 0, 0, 0
		}
	} else {
		if response.View <= controllerViewNum && latestDecisionViewNum < controllerViewNum {
			return 0, 0, 0 // no new view to report
		}
		if response.View > newViewNum && response.Seq == latestDecisionSeq+1 {
			c.Logger.Infof("Node %d collected state with view %d and sequence %d", c.ID, response.View, response.Seq)
			newViewToSave := &protos.SavedMessage{
				Content: &protos.SavedMessage_NewView{
					NewView: &protos.ViewMetadata{
						ViewId:          response.View,
						LatestSequence:  latestDecisionSeq,
						DecisionsInView: 0,
					},
				},
			}
			if err := c.State.Save(newViewToSave, false); err != nil {
				c.Logger.Panicf("Failed to save message to state, error: %v", err)
			}
			newViewNum = response.View
			newDecisionsInView = 0
		}
	}

	if latestDecisionMetadata != nil {
		c.forgetStaleInFlight(latestDecision.Proposal)
		c.maybePruneInFlight(latestDecisionMetadata)
	}

	if newViewNum > controllerViewNum {
		c.Logger.Debugf("Node %d is informing the view changer of view %d after sync of view %d and seq %d", c.ID, newViewNum, latestDecisionViewNum, latestDecisionSeq)
		c.ViewChanger.InformNewView(newViewNum)
	}

	return newViewNum, newProposalSequence, newDecisionsInView
}

// forgetStaleInFlight forgets, with a pipeline depth above one, the proposals this node still holds in flight
// that do not follow the given decided proposal (see InFlightData.forgetStale).
func (c *Controller) forgetStaleInFlight(decided types.Proposal) {
	seq := proposalSequenceOf(decided)
	if dropped := c.InFlight.forgetStale(seq, decided); len(dropped) > 0 {
		c.Logger.Infof("Node %d forgot %d proposals in flight that do not follow the decision of sequence %d, sequences %d to %d",
			c.ID, len(dropped), seq, dropped[0], dropped[len(dropped)-1])
	}
}

func (c *Controller) maybePruneInFlight(syncResultViewMD *protos.ViewMetadata) {
	// The lowest in-flight proposal; the ones above it are pruned with it when they are stale too.
	inFlight := c.InFlight.InFlightProposal()
	if inFlight == nil {
		c.Logger.Debugf("No in-flight proposal to prune")
		return
	}
	inFlightMD := &protos.ViewMetadata{}
	if err := proto.Unmarshal(inFlight.Metadata, inFlightMD); err != nil {
		c.Logger.Panicf("In-flight proposal was malformed: %v", err)
	}
	c.Logger.Debugf("In-flight proposal: view: %d, seq: %d", inFlightMD.GetViewId(), inFlightMD.GetLatestSequence())
	c.Logger.Debugf("Sync result: view: %d, seq: %d", syncResultViewMD.GetViewId(), syncResultViewMD.GetLatestSequence())

	// If in-flight sequence is higher than latest committed sequence then in-flight might still be relevant
	if syncResultViewMD.GetLatestSequence() < inFlightMD.GetLatestSequence() {
		c.Logger.Infof("In-flight sequence is %d but latest committed sequence is %d, will not delete in-flight", inFlightMD.GetLatestSequence(), syncResultViewMD.GetLatestSequence())
		return
	}
	// Else we have replicated the in-flight proposal from another node or have committed it in the past,
	// so we whenever we participate in a view change there will be no need to present this in-flight
	// as we have corresponding signatures on the proposal. In-flight proposals above the synced
	// sequence, if any, may still be relevant and stay.
	c.Logger.Infof("Synced to sequence %d, deleting in-flight as it is stale", syncResultViewMD.GetLatestSequence())
	c.InFlight.clearUpTo(syncResultViewMD.GetLatestSequence())
}

// proposalSequenceOf returns the sequence in the metadata of a proposal that is about to be, or was, delivered.
func proposalSequenceOf(proposal types.Proposal) uint64 {
	md := &protos.ViewMetadata{}
	if err := proto.Unmarshal(proposal.Metadata, md); err != nil {
		return 0
	}
	return md.GetLatestSequence()
}

func (c *Controller) fetchState() *types.ViewAndSeq {
	msg := &protos.Message{
		Content: &protos.Message_StateTransferRequest{
			StateTransferRequest: &protos.StateTransferRequest{},
		},
	}
	c.Collector.ClearCollected()
	c.BroadcastConsensus(msg)
	return c.Collector.CollectStateResponses()
}

func (c *Controller) grabSyncToken() {
	select {
	case c.syncChan <- struct{}{}:
	default:
	}
}

func (c *Controller) relinquishSyncToken() {
	select {
	case <-c.syncChan:
	default:
	}
}

// MaybePruneRevokedRequests prunes requests with different verification sequence
func (c *Controller) MaybePruneRevokedRequests() {
	oldVerSqn := c.verificationSequence.Load()
	newVerSqn := c.Verifier.VerificationSequence()
	if newVerSqn == oldVerSqn {
		return
	}
	c.verificationSequence.Store(newVerSqn)

	c.Logger.Infof("Verification sequence changed: %d --> %d", oldVerSqn, newVerSqn)
	c.RequestPool.Prune(func(req []byte) error {
		_, err := c.Verifier.VerifyRequest(req)
		return err
	})
}

// depth returns the pipeline depth in effect, PipelineDepth with 0 treated as 1.
func (c *Controller) depth() uint64 {
	if c.PipelineDepth == 0 {
		return 1
	}
	return c.PipelineDepth
}

// acquireLeaderTokens issues up to n leader tokens for the given view. The channel's capacity is the
// pipeline depth, so a token that does not fit is dropped: the leader already holds as many as it may.
func (c *Controller) acquireLeaderTokens(view Proposer, n uint64) {
	for range n {
		select {
		case c.leaderToken <- view:
		default:
			// No room, seems we're already a leader.
			return
		}
	}
}

// governTokens takes the number of tokens a decision of the given view returns and gives the number to issue.
// Without a depth governor that is the same number. With one, tokens are withheld while the governor lowers
// the depth in effect, and issued again when it raises it, so that the leader has at most that many proposals
// in flight. The depth in effect is at least one, so a token always remains in circulation.
func (c *Controller) governTokens(view Proposer, n uint64) uint64 {
	if c.DepthGovernor == nil {
		return n
	}

	before, lag := c.DepthGovernor.Depth(), view.FollowerLag()
	depth := c.DepthGovernor.OnDecision(lag)
	if depth != before {
		c.Logger.Infof("Pipeline depth in effect: %d --> %d (follower lag %d)", before, depth, lag)
	}

	withhold := c.depth() - depth
	switch {
	case withhold > c.withheldTokens:
		taken := min(n, withhold-c.withheldTokens)
		c.withheldTokens += taken
		n -= taken
	case withhold < c.withheldTokens:
		n += c.withheldTokens - withhold
		c.withheldTokens = withhold
	}

	return n
}

// barrierEnabled tells whether barriers are in effect: the application tells them apart and the depth is above one.
func (c *Controller) barrierEnabled() bool {
	return c.Barrier != nil && c.depth() > 1
}

func (c *Controller) isBarrier(proposal types.Proposal) bool {
	return c.barrierEnabled() && c.Barrier.IsBarrier(proposal)
}

// parkTokens marks that the given view has a barrier in flight and sets n of its tokens aside.
func (c *Controller) parkTokens(view Proposer, n uint64) {
	c.barrierLock.Lock()
	defer c.barrierLock.Unlock()
	c.barrierView = view
	c.parkedTokens = n
}

// parkBehindBarrier sets the token that was just taken for the given view aside if the view has a barrier in flight.
func (c *Controller) parkBehindBarrier(view Proposer) bool {
	c.barrierLock.Lock()
	defer c.barrierLock.Unlock()
	if c.barrierView == nil || c.barrierView != view {
		return false
	}
	c.parkedTokens++
	return true
}

// releaseBarrier returns the number of tokens that were parked behind the barrier of the deciding view if the
// decision is that barrier, and clears the mark.
func (c *Controller) releaseBarrier(d decision) uint64 {
	if !c.isBarrier(d.proposal) {
		return 0
	}
	c.barrierLock.Lock()
	defer c.barrierLock.Unlock()
	if c.barrierView == nil || c.barrierView != d.view {
		return 0
	}
	parked := c.parkedTokens
	c.barrierView, c.parkedTokens = nil, 0
	return parked
}

// clearBarrier forgets the barrier of the previous view and the tokens parked behind it.
func (c *Controller) clearBarrier() {
	c.barrierLock.Lock()
	defer c.barrierLock.Unlock()
	c.barrierView, c.parkedTokens = nil, 0
}

// drainLeaderTokens takes back every leader token that was not consumed.
func (c *Controller) drainLeaderTokens() {
	for {
		select {
		case <-c.leaderToken:
		default:
			return
		}
	}
}

func (c *Controller) syncOnStart(startViewNumber uint64, startProposalSequence uint64, startDecisionsInView uint64) (viewNum uint64, seq uint64, decisions uint64) {
	syncView, syncSeq, syncDecsions := c.sync()
	c.MaybePruneRevokedRequests()
	viewNum = startViewNumber
	seq = startProposalSequence
	decisions = startDecisionsInView
	if syncView > startViewNumber {
		viewNum = syncView
		decisions = syncDecsions
	}
	if syncSeq > startProposalSequence {
		seq = syncSeq
		decisions = syncDecsions
	}
	return viewNum, seq, decisions
}

// Start the controller.
// The verificationSequence is the one the requests in the pool were last pruned against,
// so that a later change of the Verifier's sequence prunes the pool again.
func (c *Controller) Start(startViewNumber uint64, startProposalSequence uint64, startDecisionsInView uint64, verificationSequence uint64, syncOnStart bool) {
	c.Logger.Debugf("Starting controller with view %d, sequence %d, and decisions %d", startViewNumber, startProposalSequence, startDecisionsInView)
	c.controllerDone.Add(2) // run and proposerLoop
	c.stopOnce = sync.Once{}
	c.syncChan = make(chan struct{}, 1)
	c.stopChan = make(chan struct{})
	c.leaderToken = make(chan Proposer, c.depth())
	c.decisionChan = make(chan decision, 1)
	c.viewChange = make(chan viewInfo, 1)
	c.abortViewChan = make(chan uint64, 1)

	Q, F := computeQuorum(c.N)
	c.Logger.Debugf("The number of nodes (N) is %d, F is %d, and the quorum size is %d", c.N, F, Q)
	c.quorum = Q

	c.verificationSequence.Store(verificationSequence)

	if syncOnStart {
		startViewNumber, startProposalSequence, startDecisionsInView = c.syncOnStart(startViewNumber, startProposalSequence, startDecisionsInView)
		c.Logger.Debugf("After sync starting controller with view %d, sequence %d, and decisions %d", startViewNumber, startProposalSequence, startDecisionsInView)
	}

	c.currViewNumber = startViewNumber
	c.currDecisionsInView = startDecisionsInView
	c.startView(startProposalSequence)

	go func() {
		defer c.controllerDone.Done()
		c.run()
	}()

	go func() {
		defer c.controllerDone.Done()
		c.proposerLoop()
	}()

	c.StartedWG.Done()
}

func (c *Controller) close() {
	c.stopOnce.Do(
		func() {
			select {
			case <-c.stopChan:
				return
			default:
				close(c.stopChan)
			}
		},
	)
}

// Stop the controller
func (c *Controller) Stop() {
	c.close()
	c.Batcher.Close()
	c.RequestPool.Close()
	c.LeaderMonitor.Close()

	c.controllerDone.Wait()

	// Drain the leader tokens if we hold any (R6); the proposer loop is gone, so none is taken anymore.
	c.drainLeaderTokens()
}

// StopWithPoolPause the controller but only stop the requests pool timers
func (c *Controller) StopWithPoolPause() {
	c.close()
	c.Batcher.Close()
	c.RequestPool.StopTimers()
	c.LeaderMonitor.Close()

	c.controllerDone.Wait()

	// Drain the leader tokens if we hold any (R6); the proposer loop is gone, so none is taken anymore.
	c.drainLeaderTokens()
}

func (c *Controller) stopped() bool {
	select {
	case <-c.stopChan:
		return true
	default:
		return false
	}
}

// Decide delivers the decision to the application
func (c *Controller) Decide(proposal types.Proposal, signatures []types.Signature, requests []types.RequestInfo) {
	c.currViewLock.RLock()
	view := c.currView
	c.currViewLock.RUnlock()

	delivered := make(chan struct{})
	d := decision{
		proposal:   proposal,
		requests:   requests,
		signatures: signatures,
		view:       view,
		delivered:  delivered,
	}
	select {
	case c.decisionChan <- d:
	case <-c.stopChan:
		// In case we are in the middle of shutting down,
		// abort deciding.
		return
	case <-view.AbortChan():
		// The controller loop is aborting this view and waits for it to stop. Do
		// not block the view, or the abort and the decision would wait for each
		// other, but do not drop the decision either: hand it to the controller
		// in the background.
		go c.enqueueDecision(d)
		return
	}

	select {
	case <-delivered: // wait for the delivery of the decision to the application
	case <-c.stopChan: // If we stopped the controller, abort delivery
	case <-view.AbortChan(): // If we stopped the view, abort delivery
	}
}

// enqueueDecision hands a decision to the controller when the view that decided it is
// already stopping. The decision was accepted by a quorum, so it must not be lost:
// the controller delivers it once it is no longer busy. If the view changer has
// already delivered the same proposal, MutuallyExclusiveDeliver skips delivering it
// again by comparing the checkpoint sequence, so the application does not receive it
// twice.
func (c *Controller) enqueueDecision(d decision) {
	select {
	case c.decisionChan <- d:
	case <-c.stopChan:
	}
}

func (c *Controller) removeDeliveredFromPool(d decision) {
	for _, reqInfo := range d.requests {
		if err := c.RequestPool.RemoveRequest(reqInfo); err != nil {
			c.Logger.Debugf("Request %s wasn't found in the pool : %s", reqInfo, err)
		}
	}
}

type viewInfo struct {
	viewNumber  uint64
	proposalSeq uint64
}

type decision struct {
	proposal   types.Proposal
	signatures []types.Signature
	requests   []types.RequestInfo
	view       Proposer      // the view that decided
	delivered  chan struct{} // closed once the decision was delivered to the application
}

// BroadcastConsensus broadcasts the message and informs the heartbeat monitor if necessary
func (c *Controller) BroadcastConsensus(m *protos.Message) {
	for _, node := range c.NodesList {
		// Do not send to yourself
		if c.ID == node {
			continue
		}
		c.SendConsensus(node, m)
	}

	if m.GetPrePrepare() != nil || m.GetPrepare() != nil || m.GetCommit() != nil {
		if leader, _ := c.iAmTheLeader(); leader {
			c.LeaderMonitor.HeartbeatWasSent()
		}
	}
}

type MutuallyExclusiveDeliver struct {
	C *Controller
}

func (med *MutuallyExclusiveDeliver) Deliver(proposal types.Proposal, signature []types.Signature) types.Reconfig {
	pendingProposalMetadata := &protos.ViewMetadata{}
	if err := proto.Unmarshal(proposal.Metadata, pendingProposalMetadata); err != nil {
		med.C.Logger.Panicf("Failed unmarshalling metadata of pending proposal: %v", err)
	}
	med.C.syncLock.Lock()
	defer med.C.syncLock.Unlock()

	// Fetch latest sequence from the latest checkpoint and compare it to the proposal that is about to be committed (pending).
	// If the pending proposal's sequence has already been committed in the past,
	// do not proceed to commit the proposal, but instead invoke a sync and update the checkpoint once more
	// to match the sync result.
	latest := med.C.latestSeq()
	if latest != 0 && latest >= pendingProposalMetadata.GetLatestSequence() {
		med.C.Logger.Infof("Attempted to deliver block %d via view change but meanwhile view change already synced to seq %d, "+
			"returning result from sync", pendingProposalMetadata.GetLatestSequence(), latest)
		syncResult := med.C.Synchronizer.Sync()
		med.C.Checkpoint.Set(syncResult.Latest.Proposal, syncResult.Latest.Signatures)
		return types.Reconfig{
			CurrentNodes:     syncResult.Reconfig.CurrentNodes,
			InLatestDecision: syncResult.Reconfig.InReplicatedDecisions,
			CurrentConfig:    syncResult.Reconfig.CurrentConfig,
		}
	}

	// view_latency_batch_save measures the Application.Deliver call, i.e. the time the application
	// takes to commit the decided batch, not the time it takes to persist a record to the WAL.
	begin := time.Now()
	result := med.C.Application.Deliver(proposal, signature)
	med.C.MetricsView.LatencyBatchSave.Observe(time.Since(begin).Seconds())

	// Only set the proposal in case it is later than the already known checkpoint.
	med.C.Checkpoint.Set(proposal, signature)

	return result
}
