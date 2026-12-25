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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opentracing/opentracing-go"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
)

type reviewStore struct {
	*fastAsyncLocalStore
	entered, release chan struct{}
}

func (s *reviewStore) CallBatchGetSync(ctx context.Context, h *kvrpcpb.Context, r *kvrpcpb.BatchGetRequest) (*kvrpcpb.BatchGetResponse, bool, error) {
	close(s.entered)
	<-s.release
	return s.fastAsyncLocalStore.CallBatchGetSync(ctx, h, r)
}

func TestReviewAsyncSubmit(t *testing.T) {
	s := &reviewStore{&fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9}}, make(chan struct{}), make(chan struct{})}
	cli := NewRPCClient(WithLocalStore(s))
	defer cli.Close()
	req := tikvrpc.NewRequest(tikvrpc.CmdBatchGet, &kvrpcpb.BatchGetRequest{Keys: [][]byte{[]byte("k")}, Version: 42})
	req.Context.Peer = &metapb.Peer{StoreId: 9}
	done := make(chan struct{})
	go func() {
		cli.SendRequestAsync(context.Background(), s.addr, req, async.NewCallback(async.NewRunLoop(), func(*tikvrpc.Response, error) {}))
		close(done)
	}()
	select {
	case <-s.entered:
	case <-time.After(2 * time.Second):
		close(s.release)
		t.Fatal("fast path not reached")
	}
	select {
	case <-done:
		t.Log("submission returned while local read was blocked")
	case <-time.After(150 * time.Millisecond):
		t.Error("submission still blocked on local read after 150ms")
	}
	close(s.release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("submission stuck after release")
	}
}

type boundedPoolProbeStore struct {
	fastAsyncLocalStore
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	calls       atomic.Int32
	firstIn     chan struct{}
	release1    chan struct{}
}

func (s *boundedPoolProbeStore) CallBatchGetSync(ctx context.Context, h *kvrpcpb.Context, r *kvrpcpb.BatchGetRequest) (*kvrpcpb.BatchGetResponse, bool, error) {
	cur := s.inFlight.Add(1)
	for {
		prev := s.maxInFlight.Load()
		if cur <= prev || s.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer s.inFlight.Add(-1)

	n := s.calls.Add(1)
	if n == 1 {
		close(s.firstIn)
		<-s.release1
	}
	return s.fastAsyncLocalStore.CallBatchGetSync(ctx, h, r)
}

func TestReviewAsyncLocalPoolBoundedAndCancellable(t *testing.T) {
	s := &boundedPoolProbeStore{
		fastAsyncLocalStore: fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9}},
		firstIn:             make(chan struct{}),
		release1:            make(chan struct{}),
	}
	// Configure 1 worker and queue capacity 1 to deterministically verify:
	// 1) concurrency bound (maxInFlight == 1)
	// 2) queued cancellation before entering store
	// 3) backpressure cancellation when queue is full
	cli := NewRPCClient(WithLocalStore(s), WithLocalAsyncPool(1, 1))
	defer cli.Close()

	mkReq := func(k string) *tikvrpc.Request {
		req := tikvrpc.NewRequest(tikvrpc.CmdBatchGet, &kvrpcpb.BatchGetRequest{Keys: [][]byte{[]byte(k)}, Version: 1})
		req.Context.Peer = &metapb.Peer{StoreId: 9}
		return req
	}

	rl1 := async.NewRunLoop()
	var req1Completed atomic.Bool
	ctx1, release1 := WithAsyncTransportCompletion(context.Background(), func() { req1Completed.Store(true) })
	cli.SendRequestAsync(ctx1, s.addr, mkReq("k1"), async.NewCallback(rl1, func(*tikvrpc.Response, error) {}))
	release1()
	<-s.firstIn
	require.False(t, req1Completed.Load(), "in-flight local call must retain transport hold while running")

	// Request 2 sits in the bounded queue of capacity 1.
	ctx2, cancel2 := context.WithCancel(context.Background())
	var req2Completed atomic.Bool
	ctx2Tracked, release2 := WithAsyncTransportCompletion(ctx2, func() { req2Completed.Store(true) })
	rl2 := async.NewRunLoop()
	var err2 error
	cli.SendRequestAsync(ctx2Tracked, s.addr, mkReq("k2"), async.NewCallback(rl2, func(_ *tikvrpc.Response, err error) {
		err2 = err
	}))

	// Request 3 hits a full queue (worker busy with k1, queue full with k2);
	// canceling ctx3 must abort submission without spawning extra workers.
	ctx3, cancel3 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel3()
	var req3Completed atomic.Bool
	ctx3Tracked, release3 := WithAsyncTransportCompletion(ctx3, func() { req3Completed.Store(true) })
	rl3 := async.NewRunLoop()
	var err3 error
	cli.SendRequestAsync(ctx3Tracked, s.addr, mkReq("k3"), async.NewCallback(rl3, func(_ *tikvrpc.Response, err error) {
		err3 = err
	}))
	release3()
	_, execErr := rl3.Exec(context.Background())
	require.NoError(t, execErr)
	require.ErrorIs(t, err3, context.DeadlineExceeded)
	require.True(t, req3Completed.Load())

	// Cancel queued Request 2 before releasing Worker 1: Request 2 must never enter CallBatchGetSync.
	cancel2()
	release2()
	_, execErr = rl2.Exec(context.Background())
	require.NoError(t, execErr)
	require.ErrorIs(t, err2, context.Canceled)

	// Release Worker 1 so it drains queued Request 2 (seeing cancellation) and finishes.
	close(s.release1)
	require.Eventually(t, req1Completed.Load, time.Second, time.Millisecond)
	require.Eventually(t, req2Completed.Load, time.Second, time.Millisecond)
	require.Equal(t, int32(1), s.maxInFlight.Load())
	require.Equal(t, int32(1), s.calls.Load(), "canceled queued request must not invoke CallBatchGetSync")
}

type spySpanContext struct {
	opentracing.SpanContext
	span *spySpan
}

type spySpan struct {
	opentracing.Span
	tracer        *spyTracer
	operationName string
	finishCount   atomic.Int32
}

func (s *spySpan) Tracer() opentracing.Tracer { return s.tracer }

func (s *spySpan) Context() opentracing.SpanContext {
	return &spySpanContext{SpanContext: s.Span.Context(), span: s}
}

func (s *spySpan) Finish() {
	s.finishCount.Add(1)
	s.Span.Finish()
}

func (s *spySpan) FinishWithOptions(opts opentracing.FinishOptions) {
	s.finishCount.Add(1)
	s.Span.FinishWithOptions(opts)
}

type spyChildEvent struct {
	opName                string
	parentOpName          string
	parentFinishedAtStart bool
}

type spyTracer struct {
	opentracing.Tracer
	mu     sync.Mutex
	spans  []*spySpan
	events []spyChildEvent
}

func newSpyTracer() *spyTracer {
	return &spyTracer{Tracer: opentracing.NoopTracer{}}
}

func (tr *spyTracer) StartSpan(operationName string, opts ...opentracing.StartSpanOption) opentracing.Span {
	var so opentracing.StartSpanOptions
	for _, o := range opts {
		o.Apply(&so)
	}
	sp := &spySpan{
		Span:          tr.Tracer.StartSpan(operationName),
		tracer:        tr,
		operationName: operationName,
	}
	tr.mu.Lock()
	tr.spans = append(tr.spans, sp)
	for _, ref := range so.References {
		if sc, ok := ref.ReferencedContext.(*spySpanContext); ok && sc.span != nil {
			tr.events = append(tr.events, spyChildEvent{
				opName:                operationName,
				parentOpName:          sc.span.operationName,
				parentFinishedAtStart: sc.span.finishCount.Load() > 0,
			})
		}
	}
	tr.mu.Unlock()
	return sp
}

func (tr *spyTracer) findSpan(prefix string) *spySpan {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	for _, sp := range tr.spans {
		if strings.HasPrefix(sp.operationName, prefix) {
			return sp
		}
	}
	return nil
}

func (tr *spyTracer) findEvent(opName string) (spyChildEvent, bool) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	for _, ev := range tr.events {
		if ev.opName == opName {
			return ev, true
		}
	}
	return spyChildEvent{}, false
}

type traceExecDetailsFastStore struct {
	fastAsyncLocalStore
	fastMiss bool
	entered  chan struct{}
	release  chan struct{}
}

func (s *traceExecDetailsFastStore) CallBatchGetSync(_ context.Context, _ *kvrpcpb.Context, r *kvrpcpb.BatchGetRequest) (*kvrpcpb.BatchGetResponse, bool, error) {
	if s.entered != nil {
		close(s.entered)
		<-s.release
	}
	if s.fastMiss {
		return nil, false, nil
	}
	pairs := make([]*kvrpcpb.KvPair, len(r.Keys))
	for i, k := range r.Keys {
		pairs[i] = &kvrpcpb.KvPair{Key: k, Value: append([]byte("v-"), k...)}
	}
	return &kvrpcpb.BatchGetResponse{
		Pairs: pairs,
		ExecDetailsV2: &kvrpcpb.ExecDetailsV2{
			TimeDetailV2: &kvrpcpb.TimeDetailV2{
				TotalRpcWallTimeNs: uint64(2 * time.Millisecond),
				ProcessWallTimeNs:  uint64(time.Millisecond),
			},
		},
	}, true, nil
}

func (s *traceExecDetailsFastStore) Call(_ context.Context, raw []byte, resp *tikvpb.BatchCommandsResponse_Response, _ time.Duration) error {
	var decoded tikvpb.BatchCommandsRequest_Request
	if err := decoded.Unmarshal(raw); err != nil {
		return err
	}
	bg := decoded.GetBatchGet()
	pairs := make([]*kvrpcpb.KvPair, len(bg.GetKeys()))
	for i, k := range bg.GetKeys() {
		pairs[i] = &kvrpcpb.KvPair{Key: k, Value: append([]byte("pb-"), k...)}
	}
	resp.Cmd = &tikvpb.BatchCommandsResponse_Response_BatchGet{
		BatchGet: &kvrpcpb.BatchGetResponse{
			Pairs: pairs,
			ExecDetailsV2: &kvrpcpb.ExecDetailsV2{
				TimeDetailV2: &kvrpcpb.TimeDetailV2{
					TotalRpcWallTimeNs: uint64(2 * time.Millisecond),
					ProcessWallTimeNs:  uint64(time.Millisecond),
				},
			},
		},
	}
	return nil
}

type traceExecDetailsGenericStore struct {
	fakeLocalStore
	entered chan struct{}
	release chan struct{}
}

func (s *traceExecDetailsGenericStore) Call(_ context.Context, _ []byte, resp *tikvpb.BatchCommandsResponse_Response, _ time.Duration) error {
	if s.entered != nil {
		close(s.entered)
		<-s.release
	}
	resp.Cmd = &tikvpb.BatchCommandsResponse_Response_Get{
		Get: &kvrpcpb.GetResponse{
			Value: []byte("v-generic"),
			ExecDetailsV2: &kvrpcpb.ExecDetailsV2{
				TimeDetailV2: &kvrpcpb.TimeDetailV2{
					TotalRpcWallTimeNs: uint64(2 * time.Millisecond),
					ProcessWallTimeNs:  uint64(time.Millisecond),
				},
			},
		},
	}
	return nil
}

func TestReviewAsyncLocalSpanFinishOrdering(t *testing.T) {
	mkBatchGet := func() *tikvrpc.Request {
		req := tikvrpc.NewRequest(tikvrpc.CmdBatchGet, &kvrpcpb.BatchGetRequest{Keys: [][]byte{[]byte("k1")}, Version: 1})
		req.Context.Peer = &metapb.Peer{StoreId: 9}
		return req
	}

	t.Run("LocalFastHandledFinishesSpanAfterAddTo", func(t *testing.T) {
		s := &traceExecDetailsFastStore{
			fastAsyncLocalStore: fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9}},
		}
		cli := NewRPCClient(WithLocalStore(s))
		defer cli.Close()

		tr := newSpyTracer()
		root := tr.StartSpan("root")
		ctx := opentracing.ContextWithSpan(util.ContextWithTraceExecDetails(context.Background()), root)

		rl := async.NewRunLoop()
		var gotResp *tikvrpc.Response
		var gotErr error
		cli.SendRequestAsync(ctx, s.addr, mkBatchGet(), async.NewCallback(rl, func(resp *tikvrpc.Response, err error) {
			gotResp, gotErr = resp, err
		}))

		require.Eventually(t, func() bool { return rl.NumRunnable() == 1 }, time.Second, time.Millisecond)
		spanRPC := tr.findSpan("rpcClient.SendRequestAsync")
		require.NotNil(t, spanRPC)
		require.Equal(t, int32(0), spanRPC.finishCount.Load(), "spanRPC must NOT be finished before entry.cb.Inject runs")

		_, err := rl.Exec(context.Background())
		require.NoError(t, err)
		require.NoError(t, gotErr)
		require.NotNil(t, gotResp)
		require.Equal(t, int32(1), spanRPC.finishCount.Load(), "spanRPC must be finished exactly once after callback")

		ev, ok := tr.findEvent("tikv.RPC")
		require.True(t, ok, "si.addTo must attach tikv.RPC child span to spanRPC")
		require.Equal(t, spanRPC.operationName, ev.parentOpName)
		require.False(t, ev.parentFinishedAtStart, "spanRPC must still be open when si.addTo attaches child spans")
	})

	t.Run("LocalFastMissFallbackCallLocalFinishesSpanAfterAddTo", func(t *testing.T) {
		s := &traceExecDetailsFastStore{
			fastAsyncLocalStore: fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9}},
			fastMiss:            true,
		}
		cli := NewRPCClient(WithLocalStore(s))
		defer cli.Close()

		tr := newSpyTracer()
		root := tr.StartSpan("root")
		ctx := opentracing.ContextWithSpan(util.ContextWithTraceExecDetails(context.Background()), root)

		rl := async.NewRunLoop()
		var gotResp *tikvrpc.Response
		var gotErr error
		cli.SendRequestAsync(ctx, s.addr, mkBatchGet(), async.NewCallback(rl, func(resp *tikvrpc.Response, err error) {
			gotResp, gotErr = resp, err
		}))

		require.Eventually(t, func() bool { return rl.NumRunnable() == 1 }, time.Second, time.Millisecond)
		spanRPC := tr.findSpan("rpcClient.SendRequestAsync")
		require.NotNil(t, spanRPC)
		require.Equal(t, int32(0), spanRPC.finishCount.Load(), "spanRPC must NOT be finished before entry.cb.Inject runs")

		_, err := rl.Exec(context.Background())
		require.NoError(t, err)
		require.NoError(t, gotErr)
		require.NotNil(t, gotResp)
		require.Equal(t, int32(1), spanRPC.finishCount.Load())

		ev, ok := tr.findEvent("tikv.RPC")
		require.True(t, ok)
		require.Equal(t, spanRPC.operationName, ev.parentOpName)
		require.False(t, ev.parentFinishedAtStart)
	})

	t.Run("LocalGenericAsyncFinishesSpanAfterAddTo", func(t *testing.T) {
		s := &traceExecDetailsGenericStore{
			fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9},
		}
		cli := NewRPCClient(WithLocalStore(s))
		defer cli.Close()

		tr := newSpyTracer()
		root := tr.StartSpan("root")
		ctx := opentracing.ContextWithSpan(util.ContextWithTraceExecDetails(context.Background()), root)

		rl := async.NewRunLoop()
		var gotResp *tikvrpc.Response
		var gotErr error
		cli.SendRequestAsync(ctx, s.addr, newLocalGetRequest(9), async.NewCallback(rl, func(resp *tikvrpc.Response, err error) {
			gotResp, gotErr = resp, err
		}))

		require.Eventually(t, func() bool { return rl.NumRunnable() == 1 }, time.Second, time.Millisecond)
		spanRPC := tr.findSpan("rpcClient.SendRequestAsync")
		require.NotNil(t, spanRPC)
		require.Equal(t, int32(0), spanRPC.finishCount.Load(), "spanRPC must NOT be finished before entry.cb.Inject runs")

		_, err := rl.Exec(context.Background())
		require.NoError(t, err)
		require.NoError(t, gotErr)
		require.NotNil(t, gotResp)
		require.Equal(t, int32(1), spanRPC.finishCount.Load())

		ev, ok := tr.findEvent("tikv.RPC")
		require.True(t, ok)
		require.Equal(t, spanRPC.operationName, ev.parentOpName)
		require.False(t, ev.parentFinishedAtStart)
	})

	t.Run("CanceledLocalAsyncFinishesSpanExactlyOnce", func(t *testing.T) {
		sFast := &traceExecDetailsFastStore{
			fastAsyncLocalStore: fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9}},
			entered:             make(chan struct{}),
			release:             make(chan struct{}),
		}
		cliFast := NewRPCClient(WithLocalStore(sFast))
		defer cliFast.Close()

		trFast := newSpyTracer()
		ctxFast, cancelFast := context.WithCancel(opentracing.ContextWithSpan(util.ContextWithTraceExecDetails(context.Background()), trFast.StartSpan("root")))
		var doneFast atomic.Bool
		ctxFastTracked, relFast := WithAsyncTransportCompletion(ctxFast, func() { doneFast.Store(true) })
		rlFast := async.NewRunLoop()
		cliFast.SendRequestAsync(ctxFastTracked, sFast.addr, mkBatchGet(), async.NewCallback(rlFast, func(*tikvrpc.Response, error) {}))
		relFast()
		<-sFast.entered
		cancelFast()
		close(sFast.release)
		require.Eventually(t, doneFast.Load, time.Second, time.Millisecond)
		_, err := rlFast.Exec(context.Background())
		require.NoError(t, err)
		spanFast := trFast.findSpan("rpcClient.SendRequestAsync")
		require.NotNil(t, spanFast)
		require.Equal(t, int32(1), spanFast.finishCount.Load())

		sGen := &traceExecDetailsGenericStore{
			fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9},
			entered:        make(chan struct{}),
			release:        make(chan struct{}),
		}
		cliGen := NewRPCClient(WithLocalStore(sGen))
		defer cliGen.Close()

		trGen := newSpyTracer()
		ctxGen, cancelGen := context.WithCancel(opentracing.ContextWithSpan(util.ContextWithTraceExecDetails(context.Background()), trGen.StartSpan("root")))
		var doneGen atomic.Bool
		ctxGenTracked, relGen := WithAsyncTransportCompletion(ctxGen, func() { doneGen.Store(true) })
		rlGen := async.NewRunLoop()
		cliGen.SendRequestAsync(ctxGenTracked, sGen.addr, newLocalGetRequest(9), async.NewCallback(rlGen, func(*tikvrpc.Response, error) {}))
		relGen()
		<-sGen.entered
		cancelGen()
		close(sGen.release)
		require.Eventually(t, doneGen.Load, time.Second, time.Millisecond)
		_, err = rlGen.Exec(context.Background())
		require.NoError(t, err)
		spanGen := trGen.findSpan("rpcClient.SendRequestAsync")
		require.NotNil(t, spanGen)
		require.Equal(t, int32(1), spanGen.finishCount.Load())
	})
}

type rcContextRaceStore struct {
	fastAsyncLocalStore
	entered        chan struct{}
	attemptDone    chan struct{}
	mutatingDone   chan struct{}
	observedPri    atomic.Uint64
	observedPenWB  atomic.Uint64
	observedSubPri atomic.Uint64
	observedSubWB  atomic.Uint64
	mismatch       atomic.Bool
}

func (s *rcContextRaceStore) inspectDuringRetry(reqCtx *kvrpcpb.Context, subCtx *kvrpcpb.Context) {
	close(s.entered)
	<-s.attemptDone
	for {
		rc := reqCtx.GetResourceControlContext()
		pri := rc.GetOverridePriority()
		wb := uint64(rc.GetPenalty().GetWriteBytes())
		subRC := subCtx.GetResourceControlContext()
		subPri := subRC.GetOverridePriority()
		subWB := uint64(subRC.GetPenalty().GetWriteBytes())
		s.observedPri.Store(pri)
		s.observedPenWB.Store(wb)
		s.observedSubPri.Store(subPri)
		s.observedSubWB.Store(subWB)
		if pri != 5 || wb != 10 || subPri != 5 || subWB != 10 {
			s.mismatch.Store(true)
		}
		select {
		case <-s.mutatingDone:
			return
		default:
		}
	}
}

func (s *rcContextRaceStore) CallGetSync(ctx context.Context, reqCtx *kvrpcpb.Context, r *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, bool, error) {
	s.inspectDuringRetry(reqCtx, r.GetContext())
	return &kvrpcpb.GetResponse{Value: []byte("v")}, true, nil
}

func (s *rcContextRaceStore) CallBatchGetSync(ctx context.Context, reqCtx *kvrpcpb.Context, r *kvrpcpb.BatchGetRequest) (*kvrpcpb.BatchGetResponse, bool, error) {
	s.inspectDuringRetry(reqCtx, r.GetContext())
	return &kvrpcpb.BatchGetResponse{}, true, nil
}

func (s *rcContextRaceStore) Call(_ context.Context, raw []byte, resp *tikvpb.BatchCommandsResponse_Response, _ time.Duration) error {
	var decoded tikvpb.BatchCommandsRequest_Request
	if err := decoded.Unmarshal(raw); err != nil {
		return err
	}
	if pw := decoded.GetPrewrite(); pw != nil {
		s.inspectDuringRetry(pw.GetContext(), pw.GetContext())
		resp.Cmd = &tikvpb.BatchCommandsResponse_Response_Prewrite{Prewrite: &kvrpcpb.PrewriteResponse{}}
	}
	return nil
}

func TestAsyncLocalAttemptTimeoutIsolatesResourceControlContext(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  func() *tikvrpc.Request
	}{
		{
			name: "Get",
			req: func() *tikvrpc.Request {
				req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{
					Key:     []byte("k1"),
					Version: 42,
				})
				req.Context.Peer = &metapb.Peer{StoreId: 9}
				req.Context.ResourceControlContext = &kvrpcpb.ResourceControlContext{
					ResourceGroupName: "rg",
					OverridePriority:  5,
					Penalty:           &rmpb.Consumption{WriteBytes: 10},
				}
				tikvrpc.AttachContext(req, req.Context)
				return req
			},
		},
		{
			name: "BatchGet",
			req: func() *tikvrpc.Request {
				req := tikvrpc.NewRequest(tikvrpc.CmdBatchGet, &kvrpcpb.BatchGetRequest{
					Keys:    [][]byte{[]byte("k1"), []byte("k2")},
					Version: 42,
				})
				req.Context.Peer = &metapb.Peer{StoreId: 9}
				req.Context.ResourceControlContext = &kvrpcpb.ResourceControlContext{
					ResourceGroupName: "rg",
					OverridePriority:  5,
					Penalty:           &rmpb.Consumption{WriteBytes: 10},
				}
				tikvrpc.AttachContext(req, req.Context)
				return req
			},
		},
		{
			name: "Prewrite",
			req: func() *tikvrpc.Request {
				req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{
					PrimaryLock:  []byte("k1"),
					StartVersion: 42,
					Mutations:    []*kvrpcpb.Mutation{{Key: []byte("k1"), Value: []byte("v1")}},
				})
				req.Context.Peer = &metapb.Peer{StoreId: 9}
				req.Context.ResourceControlContext = &kvrpcpb.ResourceControlContext{
					ResourceGroupName: "rg",
					OverridePriority:  5,
					Penalty:           &rmpb.Consumption{WriteBytes: 10},
				}
				tikvrpc.AttachContext(req, req.Context)
				return req
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &rcContextRaceStore{
				fastAsyncLocalStore: fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9}},
				entered:             make(chan struct{}),
				attemptDone:         make(chan struct{}),
				mutatingDone:        make(chan struct{}),
			}
			cli := NewRPCClient(WithLocalStore(s))
			defer cli.Close()

			req := tc.req()
			attempt1Ctx, cancel1 := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel1()

			var workerFinished atomic.Bool
			trackedCtx, releaseInitial := WithAsyncTransportCompletion(attempt1Ctx, func() {
				workerFinished.Store(true)
			})
			rl := async.NewRunLoop()
			var gotErr error
			cli.SendRequestAsync(trackedCtx, s.addr, req, async.NewCallback(rl, func(_ *tikvrpc.Response, err error) {
				gotErr = err
			}))
			releaseInitial()

			select {
			case <-s.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("local worker did not start")
			}

			// Wait for Attempt 1 to time out while the local worker is still running.
			<-attempt1Ctx.Done()
			require.Eventually(t, func() bool { return rl.NumRunnable() == 1 }, time.Second, time.Millisecond)
			_, err := rl.Exec(context.Background())
			require.NoError(t, err)
			require.ErrorIs(t, gotErr, context.DeadlineExceeded)
			close(s.attemptDone)

			// Simulate Attempt 2 mutating req.Context.ResourceControlContext and payload in place concurrently.
			for i := 0; i < 2000; i++ {
				rc := req.GetResourceControlContext()
				rc.OverridePriority = uint64(100 + i)
				rc.Penalty = &rmpb.Consumption{WriteBytes: float64(200 + i)}
				if req.Type == tikvrpc.CmdPrewrite {
					req.Prewrite().Mutations[0].Key[0] = byte('a' + i%26)
				}
			}
			close(s.mutatingDone)

			require.Eventually(t, workerFinished.Load, 2*time.Second, time.Millisecond)
			require.False(t, s.mismatch.Load(), "worker observed Attempt 2 mutations to ResourceControlContext")
			require.Equal(t, uint64(5), s.observedPri.Load())
			require.Equal(t, uint64(10), s.observedPenWB.Load())
			require.Equal(t, uint64(5), s.observedSubPri.Load())
			require.Equal(t, uint64(10), s.observedSubWB.Load())
		})
	}
}
