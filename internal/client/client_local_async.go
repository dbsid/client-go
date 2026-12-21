// Copyright 2026 TiKV Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package client

import (
	"context"
	"runtime"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/opentracing/opentracing-go"
	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pkg/errors"
	"github.com/tikv/client-go/v2/internal/resourcecontrol"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
)

type asyncTransportLifecycleKey struct{}

type asyncTransportTracker struct {
	holds   atomic.Int32
	once    sync.Once
	cleanup func()
}

// WithAsyncTransportCompletion attaches a reference-counted one-shot completion
// callback to ctx. The initial hold (1) is released when SendRequestAsync
// fulfills its callback; in-process local workers acquire an extra hold while
// queued or actively running in the local store so Store/limiter capacity
// remains held while the underlying local call is in flight, and is released as
// soon as the underlying call finishes even if the caller abandoned its RunLoop.
func WithAsyncTransportCompletion(ctx context.Context, cleanup func()) (context.Context, func()) {
	if cleanup == nil {
		return ctx, func() {}
	}
	t := &asyncTransportTracker{cleanup: cleanup}
	t.holds.Store(1)
	var initialOnce sync.Once
	releaseInitial := func() {
		initialOnce.Do(t.release)
	}
	return context.WithValue(ctx, asyncTransportLifecycleKey{}, t), releaseInitial
}

func acquireAsyncTransportHold(ctx context.Context) func() {
	if ctx == nil {
		return func() {}
	}
	t, ok := ctx.Value(asyncTransportLifecycleKey{}).(*asyncTransportTracker)
	if !ok || t == nil {
		return func() {}
	}
	for {
		cur := t.holds.Load()
		if cur <= 0 {
			return func() {}
		}
		if t.holds.CompareAndSwap(cur, cur+1) {
			var once sync.Once
			return func() {
				once.Do(t.release)
			}
		}
	}
}

func (t *asyncTransportTracker) release() {
	if t.holds.Add(-1) == 0 {
		t.once.Do(t.cleanup)
	}
}

type asyncCancelRegistryKey struct{}

type asyncCancelRegistry struct {
	mu       sync.Mutex
	canceled bool
	hooks    []func()
}

// WithAsyncCancelRegistry attaches a synchronous cancel-drain registry to ctx.
// When the caller cancels an async batch operation and calls drain() after
// submission workers have joined, non-local attempts release their initial
// transport hold immediately on the caller goroutine while in-flight local
// store attempts retain their worker hold until the underlying local call ends.
func WithAsyncCancelRegistry(ctx context.Context) (context.Context, func()) {
	r := &asyncCancelRegistry{}
	drain := func() {
		r.mu.Lock()
		r.canceled = true
		hooks := r.hooks
		r.hooks = nil
		r.mu.Unlock()
		for _, h := range hooks {
			h()
		}
	}
	return context.WithValue(ctx, asyncCancelRegistryKey{}, r), drain
}

// RegisterAsyncCancelHook registers an idempotent cancel hook on ctx if an
// async cancel registry is attached. If the registry was already drained, fn
// runs immediately.
func RegisterAsyncCancelHook(ctx context.Context, fn func()) {
	if ctx == nil || fn == nil {
		return
	}
	r, ok := ctx.Value(asyncCancelRegistryKey{}).(*asyncCancelRegistry)
	if !ok || r == nil {
		return
	}
	r.mu.Lock()
	if r.canceled {
		r.mu.Unlock()
		fn()
		return
	}
	r.hooks = append(r.hooks, fn)
	r.mu.Unlock()
}

const (
	defaultLocalAsyncMinWorkers = 32
	defaultLocalAsyncMinQueue   = 2048
	defaultLocalAsyncWorkerIdle = 5 * time.Second
)

// WithLocalAsyncPool configures the bounded worker pool and queue capacity used
// by SendRequestAsync for in-process local store requests. Zero or negative
// values fall back to defaults.
func WithLocalAsyncPool(maxWorkers, maxQueue int) Opt {
	return func(c *option) {
		c.localAsyncMaxWorkers = maxWorkers
		c.localAsyncMaxQueue = maxQueue
	}
}

type localAsyncTask struct {
	run    func()
	cancel func(error)
}

type localAsyncPool struct {
	maxWorkers int32
	workers    atomic.Int32
	busy       atomic.Int32
	queue      chan localAsyncTask
	stopCh     chan struct{}
	stopOnce   sync.Once
}

func newLocalAsyncPool(opt *option) *localAsyncPool {
	workers := max(runtime.GOMAXPROCS(0)*4, defaultLocalAsyncMinWorkers)
	if opt != nil && opt.localAsyncMaxWorkers > 0 {
		workers = opt.localAsyncMaxWorkers
	}
	queueCap := max(workers*32, defaultLocalAsyncMinQueue)
	if opt != nil && opt.localAsyncMaxQueue > 0 {
		queueCap = opt.localAsyncMaxQueue
	}
	return &localAsyncPool{
		maxWorkers: int32(workers),
		queue:      make(chan localAsyncTask, queueCap),
		stopCh:     make(chan struct{}),
	}
}

func (c *RPCClient) getLocalAsyncPool() *localAsyncPool {
	if p := c.localAsync.Load(); p != nil {
		return p
	}
	p := newLocalAsyncPool(c.option)
	if c.localAsync.CompareAndSwap(nil, p) {
		if c.closed.Load() {
			p.close()
		}
		return p
	}
	return c.localAsync.Load()
}

func (c *RPCClient) closeLocalAsyncPool() {
	if p := c.localAsync.Load(); p != nil {
		p.close()
	}
}

func (p *localAsyncPool) maybeSpawnWorker() {
	for {
		cur := p.workers.Load()
		if cur >= p.maxWorkers {
			return
		}
		select {
		case <-p.stopCh:
			return
		default:
		}
		if p.workers.CompareAndSwap(cur, cur+1) {
			go p.workerLoop()
			return
		}
	}
}

func (p *localAsyncPool) submit(ctx context.Context, task localAsyncTask) error {
	select {
	case <-p.stopCh:
		return errors.New("rpcClient is closed")
	default:
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.busy.Load()+int32(len(p.queue)) >= p.workers.Load() {
		p.maybeSpawnWorker()
	}
	select {
	case p.queue <- task:
		select {
		case <-p.stopCh:
			p.drainOnStop()
			return nil
		default:
		}
		if p.busy.Load()+int32(len(p.queue)) > p.workers.Load() {
			p.maybeSpawnWorker()
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-p.stopCh:
		return errors.New("rpcClient is closed")
	}
}

func (p *localAsyncPool) runTask(task localAsyncTask) {
	p.busy.Add(1)
	if len(p.queue) > 0 && p.busy.Load() >= p.workers.Load() {
		p.maybeSpawnWorker()
	}
	defer p.busy.Add(-1)
	task.run()
}

func (p *localAsyncPool) drainOnStop() {
	closeErr := errors.New("rpcClient is closed")
	for {
		select {
		case task := <-p.queue:
			if task.cancel != nil {
				task.cancel(closeErr)
			}
		default:
			return
		}
	}
}

func (p *localAsyncPool) workerLoop() {
	timer := time.NewTimer(defaultLocalAsyncWorkerIdle)
	defer timer.Stop()
	for {
		select {
		case <-p.stopCh:
			p.drainOnStop()
			p.workers.Add(-1)
			return
		case task := <-p.queue:
			p.runTask(task)
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(defaultLocalAsyncWorkerIdle)
		case <-timer.C:
			select {
			case task := <-p.queue:
				p.runTask(task)
				timer.Reset(defaultLocalAsyncWorkerIdle)
				continue
			default:
			}
			p.workers.Add(-1)
			if len(p.queue) > 0 {
				p.maybeSpawnWorker()
			}
			return
		}
	}
}

func (p *localAsyncPool) close() {
	p.stopOnce.Do(func() {
		close(p.stopCh)
		p.drainOnStop()
	})
}

func (c *RPCClient) isLocalFastCandidate(store LocalStore, req *tikvrpc.Request) bool {
	if store == nil || req == nil {
		return false
	}
	switch req.Type {
	case tikvrpc.CmdCop:
		_, ok := store.(LocalFastCopSyncStore)
		return ok
	case tikvrpc.CmdGet, tikvrpc.CmdBatchGet, tikvrpc.CmdPessimisticLock:
		_, ok := store.(LocalFastSyncStore)
		return ok
	default:
		return false
	}
}

// ownLocalAsyncPayload replaces req.Context and req.Req with copies whose
// caller-owned bytes and nested protobuf pointers (ResourceControlContext,
// keys, mutations, ranges, coprocessor data) are private to the request, so
// a local worker that outlives a timed-out or canceled caller never races
// with caller retries or buffer reuse.
// Get and BatchGet, the hot paths, copy only the keys into one allocation;
// other requests are deep-copied.
func ownLocalAsyncPayload(req *tikvrpc.Request) {
	req.Context = *proto.Clone(&req.Context).(*kvrpcpb.Context)
	switch r := req.Req.(type) {
	case *kvrpcpb.GetRequest:
		if r == nil {
			return
		}
		c := *r
		c.Key = cloneKeys([][]byte{r.Key})[0]
		if c.Context != nil {
			c.Context = &req.Context
		}
		req.Req = &c
	case *kvrpcpb.BatchGetRequest:
		if r == nil {
			return
		}
		c := *r
		c.Keys = cloneKeys(r.Keys)
		if c.Context != nil {
			c.Context = &req.Context
		}
		req.Req = &c
	case *kvrpcpb.PessimisticLockRequest:
		if r == nil {
			return
		}
		req.Req = proto.Clone(r).(*kvrpcpb.PessimisticLockRequest)
	case *coprocessor.Request:
		if r == nil {
			return
		}
		req.Req = proto.Clone(r).(*coprocessor.Request)
	case proto.Message:
		if r == nil {
			return
		}
		req.Req = proto.Clone(r)
	}
}

// cloneKeys copies keys into a single backing array.
func cloneKeys(keys [][]byte) [][]byte {
	n := 0
	for _, k := range keys {
		n += len(k)
	}
	buf := make([]byte, 0, n)
	out := make([][]byte, len(keys))
	for i, k := range keys {
		start := len(buf)
		buf = append(buf, k...)
		out[i] = buf[start:len(buf):len(buf)]
	}
	return out
}

func (c *RPCClient) sendRequestAsyncLocalFast(
	ctx context.Context,
	store LocalStore,
	addr string,
	req *tikvrpc.Request,
	cb async.Callback[*tikvrpc.Response],
	regionRPC *trace.Region,
	spanRPC opentracing.Span,
	useCodec bool,
) {
	var (
		traceMu       sync.Mutex
		traceFinished bool
		traceOnce     sync.Once
	)
	finishTraceLocked := func() {
		traceFinished = true
		traceOnce.Do(func() {
			if spanRPC != nil {
				spanRPC.Finish()
			}
			if regionRPC != nil {
				regionRPC.End()
			}
		})
	}
	finishTrace := func() {
		traceMu.Lock()
		finishTraceLocked()
		traceMu.Unlock()
	}
	finishTraceWithResp := func(resp *tikvrpc.Response, baseTime time.Time) {
		traceMu.Lock()
		if !traceFinished && spanRPC != nil && resp != nil && util.TraceExecDetailsEnabled(ctx) {
			if si := buildSpanInfoFromResp(resp); si != nil {
				si.addTo(spanRPC, baseTime)
			}
		}
		finishTraceLocked()
		traceMu.Unlock()
	}
	if c.closed.Load() {
		finishTrace()
		cb.Invoke(nil, errors.Errorf("rpcClient is closed"))
		return
	}
	if err := ctx.Err(); err != nil {
		getLocalCmdMetric(req.Type).err.Inc()
		finishTrace()
		cb.Invoke(nil, errors.WithStack(err))
		return
	}

	// Copy req before registering cancellation or submitting to the worker
	// pool. A canceled caller returns before a queued or running worker is
	// done, and may then reuse *req and the key buffers it points to, so the
	// worker owns private copies of every byte it can still read.
	reqCopy := *req
	ownLocalAsyncPayload(&reqCopy)
	reqType := reqCopy.Type
	storeID := reqCopy.Context.GetPeer().GetStoreId()
	bypassRC := resourcecontrol.ShouldBypass(&reqCopy)

	entry := &batchCommandsEntry{
		ctx:           ctx,
		cb:            cb,
		forwardedHost: reqCopy.ForwardedHost,
		pri:           reqCopy.GetResourceControlContext().GetOverridePriority(),
		reqArriveAt:   time.Now(),
	}
	var (
		done            atomic.Bool
		stopFn          atomic.Pointer[func() bool]
		fallbackPool    atomic.Pointer[connPool]
		fallbackMetrics atomic.Pointer[storeMetrics]
		fastStart       atomic.Int64
	)
	stopCancelWatch := func() {
		done.Store(true)
		if s := stopFn.Load(); s != nil {
			(*s)()
		}
	}

	entry.cb.Inject(func(resp *tikvrpc.Response, err error) (*tikvrpc.Response, error) {
		stopCancelWatch()
		if sm := fallbackMetrics.Load(); sm != nil {
			elapsed := time.Since(entry.reqArriveAt)
			observeBatchRequestCompletion(entry, err)
			sm.updateRPCMetrics(&reqCopy, resp, elapsed)
		}
		if resp != nil && !bypassRC {
			collectRUV2FromExecDetails(ctx, resp.GetExecDetailsV2())
		}
		baseTime := entry.reqArriveAt
		if ns := fastStart.Load(); ns > 0 {
			baseTime = time.Unix(0, ns)
		}
		finishTraceWithResp(resp, baseTime)
		if useCodec && err == nil {
			resp, err = c.option.codec.DecodeResponse(&reqCopy, resp)
		}
		if pool := fallbackPool.Load(); pool != nil {
			err = WrapErrConn(err, pool)
		}
		return resp, err
	})

	releaseHold := acquireAsyncTransportHold(ctx)
	stop := context.AfterFunc(ctx, func() {
		atomic.StoreInt32(&entry.canceled, 1)
		finishTrace()
		entry.error(ctx.Err())
	})
	stopFn.Store(&stop)
	if done.Load() {
		stop()
	}

	task := localAsyncTask{
		cancel: func(cancelErr error) {
			defer releaseHold()
			stopCancelWatch()
			finishTrace()
			if !entry.isCanceled() {
				entry.error(cancelErr)
			}
		},
		run: func() {
			holdReleased := false
			releaseOnce := func() {
				if !holdReleased {
					holdReleased = true
					releaseHold()
				}
			}
			defer releaseOnce()

			if entry.isCanceled() {
				stopCancelWatch()
				finishTrace()
				return
			}
			if err := entry.ctx.Err(); err != nil {
				getLocalCmdMetric(reqType).err.Inc()
				stopCancelWatch()
				finishTrace()
				releaseOnce()
				entry.error(errors.WithStack(err))
				return
			}

			fastStart.Store(time.Now().UnixNano())
			fastResp, fastStatus, fastErr := c.sendRequestLocalFastWithMode(entry.ctx, nil, addr, &reqCopy, 0, false, false, true)
			if fastStatus == localFastHandled {
				stopCancelWatch()
				releaseOnce()
				if entry.isCanceled() {
					finishTrace()
					return
				}
				invokeOrScheduleCallback(entry.cb, fastResp, fastErr)
				return
			}

			if entry.isCanceled() {
				stopCancelWatch()
				finishTrace()
				return
			}

			tikvrpc.AttachContext(&reqCopy, reqCopy.Context)
			batchReq := reqCopy.ToBatchCommandsRequest()
			if batchReq == nil {
				stopCancelWatch()
				finishTrace()
				releaseOnce()
				entry.error(errors.New("unsupported request type: " + reqType.String()))
				return
			}
			entry.req = batchReq

			if fastStatus == localFastFallbackGRPC {
				if err := encodeRequestCmd(entry.req); err != nil {
					stopCancelWatch()
					finishTrace()
					releaseOnce()
					entry.error(err)
					return
				}
				if entry.isCanceled() {
					releaseEncodedBatchCmd(entry.req)
					stopCancelWatch()
					finishTrace()
					return
				}
				c.queueBatchEntry(addr, storeID, entry, &fallbackPool, &fallbackMetrics)
				return
			}

			resp, fallback, err := callLocal(entry.ctx, store, entry.req, reqType, 0)
			if fallback {
				if entry.isCanceled() {
					releaseEncodedBatchCmd(entry.req)
					stopCancelWatch()
					finishTrace()
					return
				}
				c.queueBatchEntry(addr, storeID, entry, &fallbackPool, &fallbackMetrics)
				return
			}
			stopCancelWatch()
			releaseOnce()
			if entry.isCanceled() {
				finishTrace()
				return
			}
			if err != nil {
				entry.error(err)
				return
			}
			rpcResp, decodeErr := tikvrpc.FromBatchCommandsResponse(resp)
			if decodeErr != nil {
				entry.error(decodeErr)
				return
			}
			c.maybeLocalHealthFeedback(store, reqType, rpcResp)
			invokeOrScheduleCallback(entry.cb, rpcResp, nil)
		},
	}

	if submitErr := c.getLocalAsyncPool().submit(ctx, task); submitErr != nil {
		stopCancelWatch()
		finishTrace()
		releaseHold()
		if !entry.isCanceled() {
			entry.error(submitErr)
		}
	}
}
