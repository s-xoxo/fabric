// Copyright IBM Corp. All Rights Reserved.
//
// SPDX-License-Identifier: Apache-2.0
//

package bft

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hyperledger/SmartBFT/pkg/api"
	"github.com/hyperledger/SmartBFT/pkg/metrics/disabled"
	"github.com/hyperledger/SmartBFT/pkg/types"
	"golang.org/x/sync/semaphore"
)

const (
	defaultRequestTimeout    = 10 * time.Second // for unit tests only
	defaultMaxBytes          = 100 * 1024       // default max request size would be of size 100Kb
	defaultSizeOfDelElements = 1000             // default size slice of delete elements
	defaultEraseTimeout      = 5 * time.Second  // for cycle erase silice of delete elements
)

var (
	ErrReqAlreadyExists    = errors.New("request already exists")
	ErrReqAlreadyProcessed = errors.New("request already processed")
	ErrRequestTooBig       = errors.New("submitted request is too big")
	ErrSubmitTimeout       = errors.New("timeout submitting to request pool")
)

// RequestTimeoutHandler defines the methods called by request timeout timers created by time.AfterFunc.
// This interface is implemented by the bft.Controller.
type RequestTimeoutHandler interface {
	// OnRequestTimeout is called when a request timeout expires.
	OnRequestTimeout(request []byte, requestInfo types.RequestInfo)
	// OnLeaderFwdRequestTimeout is called when a leader forwarding timeout expires.
	OnLeaderFwdRequestTimeout(request []byte, requestInfo types.RequestInfo)
	// OnAutoRemoveTimeout is called when a auto-remove timeout expires.
	OnAutoRemoveTimeout(requestInfo types.RequestInfo)
}

// Pool implements a requests pool, maintaining a pool of a given size provided during
// construction. If there are more incoming requests than the given size, it will
// block during submission until there is space to submit new ones.
type Pool struct {
	logger    api.Logger
	metrics   *api.MetricsRequestPool
	inspector api.RequestInspector
	options   PoolOptions

	cancel         context.CancelFunc
	lock           sync.RWMutex
	fifo           *list.List
	semaphore      *semaphore.Weighted
	existMap       map[types.RequestInfo]*list.Element
	timeoutHandler RequestTimeoutHandler
	closed         bool
	stopped        bool
	submittedChan  chan struct{}
	sizeBytes      uint64
	delMap         map[types.RequestInfo]struct{}
	delSlice       []processedRequest

	// count and bytes mirror len(existMap) and sizeBytes, updated under the lock at the same points,
	// so that Size and SizeBytes can be read without taking the lock.
	count atomic.Int64
	bytes atomic.Uint64

	// reservedCount and reservedBytes count the requests (and their bytes) that are reserved, i.e. that
	// are part of a proposal in flight. They are a subset of existMap and sizeBytes, kept under the lock.
	reservedCount int
	reservedBytes uint64
}

// processedRequest is a request that has left the pool, and the time at which it did.
type processedRequest struct {
	info types.RequestInfo
	at   time.Time
}

// requestItem captures request related information
type requestItem struct {
	request           []byte
	timeout           *time.Timer
	additionTimestamp time.Time
	// reserved marks a request that is part of a proposal in flight: NextRequests skips it, so that it is not
	// proposed twice while the pipeline holds more than one proposal. Its timers keep running, and it still
	// counts in Size, because it still occupies the pool.
	reserved bool
}

// PoolOptions is the pool configuration
type PoolOptions struct {
	QueueSize         int64
	ForwardTimeout    time.Duration
	ComplainTimeout   time.Duration
	AutoRemoveTimeout time.Duration
	RequestMaxBytes   uint64
	SubmitTimeout     time.Duration
	Metrics           *api.MetricsRequestPool
	// ProcessedMemory is for how long the pool remembers a request that has left it, so that a copy of it
	// that arrives later is refused and not ordered a second time. Such a copy comes from a node that is behind:
	// it holds the request until it delivers the decision, and forwards it to the leader when its forward timeout
	// expires. Zero remembers the newest defaultSizeOfDelElements requests only, whatever their age, which at a
	// high enough rate is less than a forward timeout.
	ProcessedMemory time.Duration
}

// NewPool constructs new requests pool
func NewPool(log api.Logger, inspector api.RequestInspector, th RequestTimeoutHandler, options PoolOptions, submittedChan chan struct{}) *Pool {
	if options.ForwardTimeout == 0 {
		options.ForwardTimeout = defaultRequestTimeout
	}
	if options.ComplainTimeout == 0 {
		options.ComplainTimeout = defaultRequestTimeout
	}
	if options.AutoRemoveTimeout == 0 {
		options.AutoRemoveTimeout = defaultRequestTimeout
	}
	if options.RequestMaxBytes == 0 {
		options.RequestMaxBytes = defaultMaxBytes
	}
	if options.SubmitTimeout == 0 {
		options.SubmitTimeout = defaultRequestTimeout
	}
	if options.Metrics == nil {
		options.Metrics = api.NewMetricsRequestPool(&disabled.Provider{})
	}

	ctx, cancel := context.WithCancel(context.Background())

	rp := &Pool{
		cancel:         cancel,
		timeoutHandler: th,
		logger:         log,
		metrics:        options.Metrics,
		inspector:      inspector,
		fifo:           list.New(),
		semaphore:      semaphore.NewWeighted(options.QueueSize),
		existMap:       make(map[types.RequestInfo]*list.Element),
		options:        options,
		submittedChan:  submittedChan,
		delMap:         make(map[types.RequestInfo]struct{}),
		delSlice:       make([]processedRequest, 0, defaultSizeOfDelElements),
	}

	go func() {
		tic := time.NewTicker(defaultEraseTimeout)

		for {
			select {
			case <-tic.C:
				rp.eraseFromDelSlice()
			case <-ctx.Done():
				tic.Stop()

				return
			}
		}
	}()

	return rp
}

// ChangeOptions changes the options of the pool
func (rp *Pool) ChangeOptions(th RequestTimeoutHandler, options PoolOptions) {
	rp.lock.Lock()
	defer rp.lock.Unlock()

	if !rp.stopped {
		rp.logger.Errorf("Trying to change timeouts but the pool is not stopped")
		return
	}

	if options.ForwardTimeout == 0 {
		options.ForwardTimeout = defaultRequestTimeout
	}
	if options.ComplainTimeout == 0 {
		options.ComplainTimeout = defaultRequestTimeout
	}
	if options.AutoRemoveTimeout == 0 {
		options.AutoRemoveTimeout = defaultRequestTimeout
	}
	if options.RequestMaxBytes == 0 {
		options.RequestMaxBytes = defaultMaxBytes
	}
	if options.SubmitTimeout == 0 {
		options.SubmitTimeout = defaultRequestTimeout
	}

	rp.options.ForwardTimeout = options.ForwardTimeout
	rp.options.ComplainTimeout = options.ComplainTimeout
	rp.options.AutoRemoveTimeout = options.AutoRemoveTimeout
	rp.options.RequestMaxBytes = options.RequestMaxBytes
	rp.options.SubmitTimeout = options.SubmitTimeout
	rp.options.ProcessedMemory = options.ProcessedMemory

	rp.timeoutHandler = th

	rp.logger.Debugf("Changed pool timeouts")
}

func (rp *Pool) isClosed() bool {
	rp.lock.Lock()
	defer rp.lock.Unlock()

	return rp.closed
}

// Submit a request into the pool, returns an error when request is already in the pool
func (rp *Pool) Submit(request []byte) error {
	reqInfo := rp.inspector.RequestID(request)
	if rp.isClosed() {
		return fmt.Errorf("pool closed, request rejected: %s", reqInfo)
	}

	if uint64(len(request)) > rp.options.RequestMaxBytes {
		rp.metrics.CountOfFailAddRequestToPool.With(
			rp.metrics.LabelsForWith("reason", api.ReasonRequestMaxBytes)...,
		).Add(1)
		return fmt.Errorf(
			"submitted request (%d) is bigger than request max bytes (%d)",
			len(request),
			rp.options.RequestMaxBytes,
		)
	}

	rp.lock.RLock()
	_, alreadyExists := rp.existMap[reqInfo]
	_, alreadyDelete := rp.delMap[reqInfo]
	rp.lock.RUnlock()

	if alreadyExists {
		rp.logger.Debugf("request %s already exists in the pool", reqInfo)
		return ErrReqAlreadyExists
	}

	if alreadyDelete {
		rp.logger.Debugf("request %s already processed", reqInfo)
		return ErrReqAlreadyProcessed
	}

	ctx, cancel := context.WithTimeout(context.Background(), rp.options.SubmitTimeout)
	defer cancel()
	// do not wait for a semaphore with a lock, as it will prevent draining the pool.
	if err := rp.semaphore.Acquire(ctx, 1); err != nil {
		rp.metrics.CountOfFailAddRequestToPool.With(
			rp.metrics.LabelsForWith("reason", api.ReasonSemaphoreAcquireFail)...,
		).Add(1)
		return fmt.Errorf("acquiring semaphore for request: %s: %w", reqInfo, err)
	}

	reqCopy := append(make([]byte, 0), request...)

	rp.lock.Lock()
	defer rp.lock.Unlock()

	if _, existsEl := rp.existMap[reqInfo]; existsEl {
		rp.semaphore.Release(1)
		rp.logger.Debugf("request %s has been already added to the pool", reqInfo)
		return ErrReqAlreadyExists
	}

	if _, deleteEl := rp.delMap[reqInfo]; deleteEl {
		rp.semaphore.Release(1)
		rp.logger.Debugf("request %s has been already processed", reqInfo)
		return ErrReqAlreadyProcessed
	}

	to := time.AfterFunc(
		rp.options.ForwardTimeout,
		func() { rp.onRequestTO(reqCopy, reqInfo) },
	)
	if rp.stopped {
		rp.logger.Debugf("pool stopped, submitting with a stopped timer, request: %s", reqInfo)
		to.Stop()
	}
	reqItem := &requestItem{
		request:           reqCopy,
		timeout:           to,
		additionTimestamp: time.Now(),
	}

	element := rp.fifo.PushBack(reqItem)
	rp.count.Add(1)
	rp.metrics.CountOfRequestPool.Set(float64(rp.fifo.Len()))
	rp.metrics.CountOfRequestPoolAll.Add(1)
	rp.existMap[reqInfo] = element

	if len(rp.existMap) != rp.fifo.Len() {
		rp.logger.Panicf("RequestPool map and list are of different length: map=%d, list=%d", len(rp.existMap), rp.fifo.Len())
	}

	rp.logger.Debugf("Request %s submitted; started a timeout: %s", reqInfo, rp.options.ForwardTimeout)

	// notify that a request was submitted
	select {
	case rp.submittedChan <- struct{}{}:
	default:
	}

	rp.sizeBytes += uint64(len(element.Value.(*requestItem).request))
	rp.bytes.Store(rp.sizeBytes)
	rp.metrics.SizeBytesOfRequestPool.Set(float64(rp.sizeBytes))

	return nil
}

// Size returns the number of requests currently residing the pool.
// It reads a mirror of the count that is updated whenever a request is added or removed, without taking the lock.
func (rp *Pool) Size() int {
	return int(rp.count.Load())
}

// SizeBytes returns the total size in bytes of the requests currently residing the pool, without taking the lock.
func (rp *Pool) SizeBytes() uint64 {
	return rp.bytes.Load()
}

// Waiting returns the number of requests in the pool that are not part of a proposal in flight (not reserved).
func (rp *Pool) Waiting() int {
	rp.lock.RLock()
	defer rp.lock.RUnlock()

	return rp.fifo.Len() - rp.reservedCount
}

// OldestWaitingAge returns how long the oldest request that is not part of a proposal in flight (not reserved)
// has been in the pool, or 0 if there is none.
func (rp *Pool) OldestWaitingAge() time.Duration {
	rp.lock.RLock()
	defer rp.lock.RUnlock()

	for element := rp.fifo.Front(); element != nil; element = element.Next() {
		if item := element.Value.(*requestItem); !item.reserved {
			return time.Since(item.additionTimestamp)
		}
	}
	return 0
}

// NextRequests returns the next requests to be batched.
// It returns at most maxCount requests, and at most maxSizeBytes, in a newly allocated slice.
// Return variable full indicates that the batch cannot be increased further by calling again with the same arguments.
func (rp *Pool) NextRequests(maxCount int, maxSizeBytes uint64, check bool) (batch [][]byte, full bool) {
	rp.lock.Lock()
	defer rp.lock.Unlock()

	// Reserved requests are part of a proposal in flight and are not available for a new batch.
	if check {
		if (len(rp.existMap)-rp.reservedCount < maxCount) && (rp.sizeBytes-rp.reservedBytes < maxSizeBytes) {
			return nil, false
		}
	}

	count := min(rp.fifo.Len()-rp.reservedCount, maxCount)
	var totalSize uint64
	batch = make([][]byte, 0, count)
	for element := rp.fifo.Front(); element != nil && len(batch) < count; element = element.Next() {
		item := element.Value.(*requestItem)
		if item.reserved {
			continue
		}
		req := item.request
		reqLen := uint64(len(req))
		if totalSize+reqLen > maxSizeBytes {
			rp.logger.Debugf("Returning batch of %d requests totalling %dB as it exceeds threshold of %dB",
				len(batch), totalSize, maxSizeBytes)
			return batch, true
		}
		batch = append(batch, req)
		totalSize += reqLen
	}

	fullS := totalSize >= maxSizeBytes
	fullC := len(batch) == maxCount
	full = fullS || fullC
	if len(batch) > 0 {
		rp.logger.Debugf("Returning batch of %d requests totalling %dB",
			len(batch), totalSize)
	}
	return batch, full
}

// Prune removes requests for which the given predicate returns error.
func (rp *Pool) Prune(predicate func([]byte) error) {
	reqVec, infoVec := rp.copyRequests()

	var numPruned int
	for i, req := range reqVec {
		err := predicate(req)
		if err == nil {
			continue
		}

		if remErr := rp.RemoveRequest(infoVec[i]); remErr != nil {
			rp.logger.Debugf("Failed to prune request: %s; predicate error: %s; remove error: %s", infoVec[i], err, remErr)
		} else {
			rp.logger.Debugf("Pruned request: %s; predicate error: %s", infoVec[i], err)
			numPruned++
		}
	}

	rp.logger.Debugf("Pruned %d requests", numPruned)
}

func (rp *Pool) copyRequests() (requestVec [][]byte, infoVec []types.RequestInfo) {
	rp.lock.Lock()
	defer rp.lock.Unlock()

	requestVec = make([][]byte, len(rp.existMap))
	infoVec = make([]types.RequestInfo, len(rp.existMap))

	var i int
	for info, item := range rp.existMap {
		infoVec[i] = info
		requestVec[i] = item.Value.(*requestItem).request
		i++
	}

	return
}

// RemoveRequest removes the given request from the pool.
func (rp *Pool) RemoveRequest(requestInfo types.RequestInfo) error {
	rp.lock.Lock()
	defer rp.lock.Unlock()

	element, exist := rp.existMap[requestInfo]
	if !exist {
		rp.moveToDelSlice(requestInfo)
		errStr := fmt.Sprintf("request %s is not in the pool at remove time", requestInfo)
		rp.logger.Debugf("%s", errStr)
		return errors.New(errStr)
	}

	rp.deleteRequest(element, requestInfo)
	rp.sizeBytes -= uint64(len(element.Value.(*requestItem).request))
	rp.bytes.Store(rp.sizeBytes)
	rp.metrics.SizeBytesOfRequestPool.Set(float64(rp.sizeBytes))
	return nil
}

// Reserve marks the given requests as part of a proposal in flight, so that NextRequests does not return them
// again until they are removed (delivered) or the reservations are released by UnreserveAll (a new view).
// Requests that are not in the pool, or are already reserved, are ignored.
func (rp *Pool) Reserve(requests []types.RequestInfo) {
	rp.lock.Lock()
	defer rp.lock.Unlock()

	for _, requestInfo := range requests {
		element, exist := rp.existMap[requestInfo]
		if !exist {
			continue
		}
		item := element.Value.(*requestItem)
		if item.reserved {
			continue
		}
		item.reserved = true
		rp.reservedCount++
		rp.reservedBytes += uint64(len(item.request))
	}
}

// UnreserveAll releases every reservation. Reservations belong to the view that proposed the requests, so a
// view that starts releases what the previous view left, and the requests are available to be proposed again.
func (rp *Pool) UnreserveAll() {
	rp.lock.Lock()
	defer rp.lock.Unlock()

	if rp.reservedCount == 0 {
		return
	}
	for _, element := range rp.existMap {
		element.Value.(*requestItem).reserved = false
	}
	rp.reservedCount = 0
	rp.reservedBytes = 0
}

func (rp *Pool) deleteRequest(element *list.Element, requestInfo types.RequestInfo) {
	item := element.Value.(*requestItem)
	item.timeout.Stop()
	if item.reserved {
		// A removed request releases its reservation with it.
		item.reserved = false
		rp.reservedCount--
		rp.reservedBytes -= uint64(len(item.request))
	}

	rp.fifo.Remove(element)
	rp.count.Add(-1)
	rp.metrics.CountOfRequestPool.Set(float64(rp.fifo.Len()))
	rp.metrics.LatencyOfRequestPool.Observe(time.Since(item.additionTimestamp).Seconds())
	delete(rp.existMap, requestInfo)
	rp.moveToDelSlice(requestInfo)
	rp.logger.Debugf("Removed request %s from request pool", requestInfo)
	rp.semaphore.Release(1)

	if len(rp.existMap) != rp.fifo.Len() {
		rp.logger.Panicf("RequestPool map and list are of different length: map=%d, list=%d", len(rp.existMap), rp.fifo.Len())
	}
}

func (rp *Pool) moveToDelSlice(requestInfo types.RequestInfo) {
	_, exist := rp.delMap[requestInfo]
	if exist {
		return
	}

	rp.delMap[requestInfo] = struct{}{}
	rp.delSlice = append(rp.delSlice, processedRequest{info: requestInfo, at: time.Now()})
}

func (rp *Pool) eraseFromDelSlice() {
	rp.lock.RLock()
	l := len(rp.delSlice)
	rp.lock.RUnlock()

	if l <= defaultSizeOfDelElements {
		return
	}

	rp.lock.Lock()
	defer rp.lock.Unlock()

	n := len(rp.delSlice) - defaultSizeOfDelElements
	if rp.options.ProcessedMemory > 0 {
		// the slice is in the order of removal, so those that are still remembered follow those that are not
		horizon := time.Now().Add(-rp.options.ProcessedMemory)
		n = sort.Search(n, func(i int) bool { return !rp.delSlice[i].at.Before(horizon) })
	}

	for _, r := range rp.delSlice[:n] {
		delete(rp.delMap, r.info)
	}

	rp.delSlice = rp.delSlice[n:]
}

// Close removes all the requests, stops all the timeout timers.
func (rp *Pool) Close() {
	rp.lock.Lock()
	defer rp.lock.Unlock()

	rp.closed = true

	for requestInfo, element := range rp.existMap {
		rp.deleteRequest(element, requestInfo)
	}

	rp.cancel()
}

// StopTimers stops all the timeout timers attached to the pending requests, and marks the pool as "stopped".
// This which prevents submission of new requests, and renewal of timeouts by timer go-routines that where running
// at the time of the call to StopTimers().
func (rp *Pool) StopTimers() {
	rp.lock.Lock()
	defer rp.lock.Unlock()

	rp.stopped = true

	for _, element := range rp.existMap {
		item := element.Value.(*requestItem)
		item.timeout.Stop()
	}

	rp.logger.Debugf("Stopped all timers: size=%d", len(rp.existMap))
}

// RestartTimers restarts all the timeout timers attached to the pending requests, as RequestForwardTimeout, and re-allows
// submission of new requests.
func (rp *Pool) RestartTimers() {
	rp.lock.Lock()
	defer rp.lock.Unlock()

	rp.stopped = false

	for reqInfo, element := range rp.existMap {
		item := element.Value.(*requestItem)
		item.timeout.Stop()
		ri := reqInfo
		to := time.AfterFunc(
			rp.options.ForwardTimeout,
			func() { rp.onRequestTO(item.request, ri) },
		)
		item.timeout = to
	}

	rp.logger.Debugf("Restarted all timers: size=%d", len(rp.existMap))
}

// called by the goroutine spawned by time.AfterFunc
func (rp *Pool) onRequestTO(request []byte, reqInfo types.RequestInfo) {
	rp.lock.Lock()

	element, contains := rp.existMap[reqInfo]
	if !contains {
		rp.lock.Unlock()
		rp.logger.Debugf("Request %s no longer in pool", reqInfo)
		return
	}

	if rp.closed || rp.stopped {
		rp.lock.Unlock()
		rp.logger.Debugf("Pool stopped, will NOT start a leader-forwarding timeout")
		return
	}

	// start a second timeout
	item := element.Value.(*requestItem)
	item.timeout = time.AfterFunc(
		rp.options.ComplainTimeout,
		func() { rp.onLeaderFwdRequestTO(request, reqInfo) },
	)
	rp.logger.Debugf("Request %s; started a leader-forwarding timeout: %s", reqInfo, rp.options.ComplainTimeout)

	rp.lock.Unlock()

	// may take time, in case Comm channel to leader is full; hence w/o the lock.
	rp.logger.Debugf("Request %s timeout expired, going to send to leader", reqInfo)
	rp.metrics.CountOfLeaderForwardRequest.Add(1)
	rp.timeoutHandler.OnRequestTimeout(request, reqInfo)
}

// called by the goroutine spawned by time.AfterFunc
func (rp *Pool) onLeaderFwdRequestTO(request []byte, reqInfo types.RequestInfo) {
	rp.lock.Lock()

	element, contains := rp.existMap[reqInfo]
	if !contains {
		rp.lock.Unlock()
		rp.logger.Debugf("Request %s no longer in pool", reqInfo)
		return
	}

	if rp.closed || rp.stopped {
		rp.lock.Unlock()
		rp.logger.Debugf("Pool stopped, will NOT start auto-remove timeout")
		return
	}

	// start a third timeout
	item := element.Value.(*requestItem)
	item.timeout = time.AfterFunc(
		rp.options.AutoRemoveTimeout,
		func() { rp.onAutoRemoveTO(reqInfo) },
	)
	rp.logger.Debugf("Request %s; started auto-remove timeout: %s", reqInfo, rp.options.AutoRemoveTimeout)

	rp.lock.Unlock()

	// may take time, in case Comm channel is full; hence w/o the lock.
	rp.logger.Debugf("Request %s leader-forwarding timeout expired, going to complain on leader", reqInfo)
	rp.metrics.CountTimeoutTwoStep.Add(1)
	rp.timeoutHandler.OnLeaderFwdRequestTimeout(request, reqInfo)
}

// called by the goroutine spawned by time.AfterFunc
func (rp *Pool) onAutoRemoveTO(reqInfo types.RequestInfo) {
	rp.logger.Debugf("Request %s auto-remove timeout expired, going to remove from pool", reqInfo)
	if err := rp.RemoveRequest(reqInfo); err != nil {
		rp.logger.Errorf("Removal of request %s failed; error: %s", reqInfo, err)
		return
	}
	rp.metrics.CountOfDeleteRequestPool.Add(1)
	rp.timeoutHandler.OnAutoRemoveTimeout(reqInfo)
}
