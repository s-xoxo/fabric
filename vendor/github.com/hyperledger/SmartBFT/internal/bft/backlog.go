// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"sort"
	"sync"

	protos "github.com/hyperledger/SmartBFT/smartbftprotos"
)

// MessageBacklog keeps, at a pipeline depth above one, the pre-prepares and votes of the sequences a follower
// has not delivered yet, outside the view that processes them. A view keeps the messages of the sequences up
// to acceptDepth above its low watermark, and loses all of them when it ends; the messages that arrive while
// the node synchronizes are not kept at all. A node that synchronizes while the others go on deciding
// therefore starts its next view at a sequence whose pre-prepare was sent before the view existed: it cannot
// decide that sequence, sees the commits of higher ones, and synchronizes again, for as long as decisions keep
// coming faster than a synchronization returns. The backlog is filled by the controller, whether a view runs
// or not, and read by the view as its window reaches a sequence, so that a view that starts after a
// synchronization finds the messages of the sequences that follow the one it synchronized to.
//
// It holds the messages of one view number, for the sequences [low, low+size). A pre-prepare of the leader for
// a sequence above that range moves the range up; a vote outside it is dropped. What it holds is not verified:
// the view verifies a message when it reads it, exactly as when it arrives.
type MessageBacklog struct {
	size uint64

	lock sync.Mutex
	view uint64
	low  uint64
	seqs map[uint64]*backlogSeq
}

type backlogSeq struct {
	prePrepare *incMsg
	prepares   map[uint64]*protos.Message
	commits    map[uint64]*protos.Message
}

// NewMessageBacklog returns the backlog of a node with the given pipeline depth, nil with a depth of one: a
// nil backlog keeps nothing and holds nothing.
func NewMessageBacklog(depth uint64) *MessageBacklog {
	if depth <= 1 {
		return nil
	}
	return &MessageBacklog{size: catchUpDepth(depth), seqs: make(map[uint64]*backlogSeq)}
}

// Add keeps a pre-prepare, prepare or commit of the given view; leader is the leader of that view.
func (b *MessageBacklog) Add(view, leader, sender uint64, m *protos.Message) {
	if b == nil || viewNumber(m) != view {
		return
	}
	seq := proposalSequence(m)

	b.lock.Lock()
	defer b.lock.Unlock()

	if b.view != view {
		b.view, b.low = view, 0
		clear(b.seqs)
	}
	if seq < b.low {
		return
	}
	pp := m.GetPrePrepare()
	if pp != nil && sender != leader {
		return
	}
	if seq-b.low >= b.size {
		if pp == nil {
			return
		}
		b.advance(seq - b.size + 1)
	}

	held := b.seqs[seq]
	if held == nil {
		held = &backlogSeq{prepares: make(map[uint64]*protos.Message), commits: make(map[uint64]*protos.Message)}
		b.seqs[seq] = held
	}
	switch {
	case pp != nil:
		if held.prePrepare == nil {
			held.prePrepare = &incMsg{Message: m, sender: sender}
		}
	case m.GetPrepare() != nil:
		held.prepares[sender] = m
	case m.GetCommit() != nil:
		held.commits[sender] = m
	}
}

// Messages returns what is held for a sequence of the given view: the pre-prepare first, then the prepares
// and the commits, each by sender.
func (b *MessageBacklog) Messages(view, seq uint64) []*incMsg {
	if b == nil {
		return nil
	}
	b.lock.Lock()
	defer b.lock.Unlock()

	held := b.seqs[seq]
	if b.view != view || held == nil {
		return nil
	}
	msgs := make([]*incMsg, 0, 1+len(held.prepares)+len(held.commits))
	if held.prePrepare != nil {
		msgs = append(msgs, held.prePrepare)
	}
	for _, votes := range []map[uint64]*protos.Message{held.prepares, held.commits} {
		first := len(msgs)
		for sender, m := range votes {
			msgs = append(msgs, &incMsg{Message: m, sender: sender})
		}
		sort.Slice(msgs[first:], func(i, j int) bool { return msgs[first+i].sender < msgs[first+j].sender })
	}
	return msgs
}

// Advance forgets the sequences below low, which the node delivered.
func (b *MessageBacklog) Advance(view, low uint64) {
	if b == nil {
		return
	}
	b.lock.Lock()
	defer b.lock.Unlock()
	if b.view == view {
		b.advance(low)
	}
}

func (b *MessageBacklog) advance(low uint64) {
	if low <= b.low {
		return
	}
	if low-b.low > uint64(len(b.seqs)) {
		for seq := range b.seqs {
			if seq < low {
				delete(b.seqs, seq)
			}
		}
	} else {
		for seq := b.low; seq < low; seq++ {
			delete(b.seqs, seq)
		}
	}
	b.low = low
}
