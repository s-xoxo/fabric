// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

// DepthGovernor decides how many proposals a leader keeps in flight when Configuration.AdaptiveDepth is set:
// fewer than the pipeline depth W while a follower lags behind the leader, W again once it caught up.
//
// The lag of a follower is how many sequences the leader delivered past the highest sequence that follower
// voted for (View.FollowerLag). The followers of the commit quorum have a lag of zero, so what the governor
// sees is a follower the quorum did not wait for. Such a follower keeps the messages of 4W sequences
// above its own window and falls back to a sync past that, which a pipeline of W proposals reaches W times
// sooner than the sequential protocol does. The governor trades throughput for the time that follower needs:
//
//	lag >= W        the depth is halved, down to one
//	lag <= W/2      the depth is raised by one, up to W
//	otherwise       the depth is kept
//
// with at least W decisions between two changes, so that the proposals that were in flight when the depth
// changed are delivered before the lag is judged again. It has no throughput objective: with no lagging
// follower the depth stays at W.
//
// The f followers furthest behind are not counted: otherwise f nodes that withhold their votes would lower
// the throughput of the whole cluster. The price is that the governor cannot tell a slow follower from a
// faulty one, and with N = 3f+1 or 3f+2 it never lowers the depth, because every follower that is counted is
// one the quorum waited for. It acts only with N = 3f+3, or when more than f followers lag.
//
// It is used by the controller's goroutine only.
type DepthGovernor struct {
	max         uint64 // the pipeline depth W
	depth       uint64 // the depth in effect, in [1, max]
	sinceChange uint64 // decisions since the depth last changed
}

// NewDepthGovernor returns a governor for the given pipeline depth, which is the depth it starts at.
func NewDepthGovernor(depth uint64) *DepthGovernor {
	if depth == 0 {
		depth = 1
	}
	return &DepthGovernor{max: depth, depth: depth, sinceChange: depth}
}

// Depth returns the depth in effect.
func (g *DepthGovernor) Depth() uint64 {
	return g.depth
}

// Reset returns to the pipeline depth: a new view starts with all of its tokens.
func (g *DepthGovernor) Reset() {
	g.depth, g.sinceChange = g.max, g.max
}

// OnDecision takes the follower lag observed when a proposal was delivered and returns the depth in effect
// from then on.
func (g *DepthGovernor) OnDecision(lag uint64) uint64 {
	if g.sinceChange < g.max {
		g.sinceChange++
		return g.depth
	}

	switch {
	case lag >= g.max && g.depth > 1:
		g.depth /= 2
		g.sinceChange = 0
	case lag <= g.max/2 && g.depth < g.max:
		g.depth++
		g.sinceChange = 0
	}

	return g.depth
}
