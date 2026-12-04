/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package smartbft

import (
	"github.com/hyperledger/SmartBFT/pkg/api"
	"github.com/hyperledger/SmartBFT/pkg/types"
	"github.com/hyperledger/fabric-lib-go/common/flogging"
)

// The consensus library finds these optional dependencies by type assertion.
var (
	_ api.PipelineAssembler = (*Assembler)(nil)
	_ api.PipelineVerifier  = (*Verifier)(nil)
	_ api.PipelineBarrier   = (*Verifier)(nil)
)

// PipelineConfig holds the options of the consensus library that are not part of the channel configuration.
// They are read from the Consensus section of orderer.yaml, so every consenter of a channel has to be given
// the same values.
type PipelineConfig struct {
	// PipelineDepthMax is the maximum number of proposals a leader may have in flight at the same time.
	// 0 and 1 keep the original behaviour of one proposal at a time.
	PipelineDepthMax uint64
	// AdaptiveBatch lets the consensus library adjust the batch size and timeout at runtime.
	AdaptiveBatch bool
	// AdaptiveDepth lets a leader lower the number of proposals in flight while a follower lags.
	// It has no effect without a PipelineDepthMax above one.
	AdaptiveDepth bool
	// SyncFollow makes a sync with the "consensus" replication policy go on past its target height for as
	// long as the cluster keeps handing it blocks, so that a node that syncs while the cluster is ordering
	// ends within reach of the cluster. It is not an option of the consensus library and needs no pipeline.
	SyncFollow bool
}

// pipelineConfigOf returns the pipeline options a configuration carries.
func pipelineConfigOf(config types.Configuration) PipelineConfig {
	return PipelineConfig{
		PipelineDepthMax: config.PipelineDepthMax,
		AdaptiveBatch:    config.AdaptiveBatch,
		AdaptiveDepth:    config.AdaptiveDepth,
	}
}

// Apply returns the configuration with the pipeline options set. The channel configuration decides whether
// the options are valid (a depth above one requires leader rotation to be off and a large enough request
// pool), and it can change at runtime, so options that are not valid with it are not applied: the
// configuration is returned as it is and the node keeps the original behaviour.
func (pc PipelineConfig) Apply(config types.Configuration, logger *flogging.FabricLogger) types.Configuration {
	if pc.PipelineDepthMax <= 1 && !pc.AdaptiveBatch {
		return config
	}

	applied := config
	applied.PipelineDepthMax = pc.PipelineDepthMax
	applied.AdaptiveBatch = pc.AdaptiveBatch
	applied.AdaptiveDepth = pc.AdaptiveDepth

	if err := applied.Validate(); err != nil {
		logger.Warnf("Pipeline options %+v are not valid with the channel configuration and are ignored: %v", pc, err)
		return config
	}

	logger.Infof("Pipeline options applied: depth %d, adaptive batch %v, adaptive depth %v",
		applied.EffectivePipelineDepth(), applied.AdaptiveBatch, applied.AdaptiveDepth)

	return applied
}
