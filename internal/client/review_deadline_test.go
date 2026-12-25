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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util/async"
)

type slowMissStore struct {
	*fastAsyncLocalStore
	received time.Duration
}

func (s *slowMissStore) CallGetSync(context.Context, *kvrpcpb.Context, *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, bool, error) {
	time.Sleep(20 * time.Millisecond)
	return nil, false, nil
}

func (s *slowMissStore) Call(ctx context.Context, req []byte, resp *tikvpb.BatchCommandsResponse_Response, timeout time.Duration) error {
	s.received = timeout
	return s.fakeLocalStore.Call(ctx, req, resp, timeout)
}

func TestReviewDeadline(t *testing.T) {
	s := &slowMissStore{fastAsyncLocalStore: &fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}}}
	cli := NewRPCClient(WithLocalStore(s))
	defer cli.Close()
	start := time.Now()
	_, err := cli.SendRequest(context.Background(), s.addr, newLocalGetRequest(7), 5*time.Millisecond)
	if s.received > 0 || err == nil {
		t.Errorf("5ms budget, elapsed %v, generic timeout %v, result %v", time.Since(start), s.received, err)
	}
}

type budgetProbeStore struct {
	fastAsyncLocalStore
	fastSleep          time.Duration
	fastMiss           bool
	genericUnavailable bool
	genericCalls       atomic.Int32
	receivedTimeout    atomic.Int64
	receivedMaxExecMs  atomic.Uint64
	hasCtxDeadline     atomic.Bool
}

func (s *budgetProbeStore) CallGetSync(ctx context.Context, reqCtx *kvrpcpb.Context, req *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, bool, error) {
	s.recordFastCtx(reqCtx)
	if s.fastSleep > 0 {
		time.Sleep(s.fastSleep)
	}
	if s.fastMiss {
		return nil, false, nil
	}
	return s.fastAsyncLocalStore.CallGetSync(ctx, reqCtx, req)
}

func (s *budgetProbeStore) Call(ctx context.Context, raw []byte, resp *tikvpb.BatchCommandsResponse_Response, timeout time.Duration) error {
	s.genericCalls.Add(1)
	s.receivedTimeout.Store(int64(timeout))
	_, ok := ctx.Deadline()
	s.hasCtxDeadline.Store(ok)
	var decoded tikvpb.BatchCommandsRequest_Request
	if err := decoded.Unmarshal(raw); err == nil && decoded.GetGet() != nil {
		s.receivedMaxExecMs.Store(decoded.GetGet().GetContext().GetMaxExecutionDurationMs())
	}
	if s.genericUnavailable {
		return ErrLocalStoreUnavailable
	}
	return s.fakeLocalStore.Call(ctx, raw, resp, timeout)
}

func TestReviewDeadlineRemainingBudgetParentDeadlineAndRetryPreservation(t *testing.T) {
	t.Run("RemainingBudgetForwardedToFallbackAndRequestPreservedForUpperRetry", func(t *testing.T) {
		s := &budgetProbeStore{
			fastAsyncLocalStore: fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}},
			fastSleep:           20 * time.Millisecond,
			fastMiss:            true,
		}
		cli := NewRPCClient(WithLocalStore(s))
		defer cli.Close()

		req := newLocalGetRequest(7)
		req.Context.MaxExecutionDurationMs = 30000

		resp, err := cli.SendRequest(context.Background(), s.addr, req, 100*time.Millisecond)
		require.NoError(t, err)
		require.Equal(t, []byte("v-k1"), resp.Resp.(*kvrpcpb.GetResponse).GetValue())
		require.Equal(t, int32(1), s.genericCalls.Load())
		require.True(t, s.hasCtxDeadline.Load(), "fallback stage ctx must carry the shared attempt deadline")

		rem := time.Duration(s.receivedTimeout.Load())
		require.Greater(t, rem, time.Duration(0))
		require.LessOrEqual(t, rem, 85*time.Millisecond, "generic stage must receive reduced remaining budget")
		require.Greater(t, s.receivedMaxExecMs.Load(), uint64(0))
		require.LessOrEqual(t, s.receivedMaxExecMs.Load(), uint64(85))
		// Upper-layer retry must retain original MaxExecutionDurationMs on req.Context.
		require.Equal(t, uint64(30000), req.Context.MaxExecutionDurationMs)
	})

	t.Run("ParentCtxDeadlineEarlierThanTimeoutWins", func(t *testing.T) {
		s := &budgetProbeStore{
			fastAsyncLocalStore: fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}},
			fastSleep:           25 * time.Millisecond,
			fastMiss:            true,
		}
		cli := NewRPCClient(WithLocalStore(s))
		defer cli.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Millisecond)
		defer cancel()
		_, err := cli.SendRequest(ctx, s.addr, newLocalGetRequest(7), 5*time.Second)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Zero(t, s.genericCalls.Load(), "must not invoke generic fallback after parent ctx deadline expired")
	})

	t.Run("GenericUnavailableDoesNotDialGRPCAfterBudgetExhausted", func(t *testing.T) {
		s := &budgetProbeStore{
			fastAsyncLocalStore: fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}},
			fastSleep:           20 * time.Millisecond,
			fastMiss:            true,
			genericUnavailable:  true,
		}
		cli := NewRPCClient(WithLocalStore(s))
		defer cli.Close()

		_, err := cli.SendRequest(context.Background(), s.addr, newLocalGetRequest(7), 5*time.Millisecond)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		cli.RLock()
		poolCount := len(cli.connPools)
		cli.RUnlock()
		require.Zero(t, poolCount, "must not dial gRPC after attempt budget is already exhausted")
	})

	t.Run("PositiveSubMillisecondBudgetClampsTo1MsNeverZero", func(t *testing.T) {
		s := &budgetProbeStore{
			fastAsyncLocalStore: fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}},
		}
		cli := NewRPCClient(WithLocalStore(s))
		defer cli.Close()

		req := newLocalGetRequest(7)
		req.Context.MaxExecutionDurationMs = 0
		resp, err := cli.SendRequest(context.Background(), s.addr, req, 500*time.Microsecond)
		require.NoError(t, err)
		require.Equal(t, []byte("get:k1"), resp.Resp.(*kvrpcpb.GetResponse).GetValue())
		require.Equal(t, uint64(1), s.lastMaxExecMs.Load(), "500us budget must round up to 1ms, never 0")

		// Fallback path with sub-millisecond budget must also encode MaxExecutionDurationMs == 1.
		s.fastMiss = true
		resp, err = cli.SendRequest(context.Background(), s.addr, newLocalGetRequest(7), 700*time.Microsecond)
		if err == nil {
			require.Equal(t, []byte("v-k1"), resp.Resp.(*kvrpcpb.GetResponse).GetValue())
			require.Equal(t, uint64(1), s.receivedMaxExecMs.Load(), "sub-ms fallback budget must encode 1ms, never 0")
		}
	})
}

func TestReviewDeadlineAsyncQueueExhaustionAndFallback(t *testing.T) {
	// 1. Budget exhausted while queued in bounded local worker pool must skip store execution.
	blocker := &reviewStore{
		fastAsyncLocalStore: &fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9}},
		entered:             make(chan struct{}),
		release:             make(chan struct{}),
	}
	cli := NewRPCClient(WithLocalStore(blocker), WithLocalAsyncPool(1, 4))
	defer cli.Close()

	mkBatchGet := func(k string) *tikvrpc.Request {
		r := tikvrpc.NewRequest(tikvrpc.CmdBatchGet, &kvrpcpb.BatchGetRequest{Keys: [][]byte{[]byte(k)}, Version: 1})
		r.Context.Peer = &metapb.Peer{StoreId: 9}
		return r
	}

	rl1 := async.NewRunLoop()
	cli.SendRequestAsync(context.Background(), blocker.addr, mkBatchGet("k1"), async.NewCallback(rl1, func(*tikvrpc.Response, error) {}))
	<-blocker.entered

	// Queue k2 with an 8ms deadline while worker 1 holds the single slot for 25ms.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 8*time.Millisecond)
	defer cancel2()
	rl2 := async.NewRunLoop()
	var err2 error
	cli.SendRequestAsync(ctx2, blocker.addr, mkBatchGet("k2"), async.NewCallback(rl2, func(_ *tikvrpc.Response, err error) {
		err2 = err
	}))
	time.Sleep(25 * time.Millisecond)
	close(blocker.release)

	_, execErr := rl1.Exec(context.Background())
	require.NoError(t, execErr)
	_, execErr = rl2.Exec(context.Background())
	require.NoError(t, execErr)
	require.ErrorIs(t, err2, context.DeadlineExceeded)
	require.Equal(t, int32(1), blocker.fastBatchGetCalls.Load(), "expired queued async request must not invoke CallBatchGetSync")

	// 2. Async fast miss after exhausting ctx deadline must not invoke generic LocalStore.Call.
	slowAsync := &budgetProbeStore{
		fastAsyncLocalStore: fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}},
		fastSleep:           25 * time.Millisecond,
		fastMiss:            true,
	}
	cli2 := NewRPCClient(WithLocalStore(slowAsync))
	defer cli2.Close()

	ctx3, cancel3 := context.WithTimeout(context.Background(), 8*time.Millisecond)
	defer cancel3()
	rl3 := async.NewRunLoop()
	var err3 error
	cli2.SendRequestAsync(ctx3, slowAsync.addr, newLocalGetRequest(7), async.NewCallback(rl3, func(_ *tikvrpc.Response, err error) {
		err3 = err
	}))
	_, execErr = rl3.Exec(context.Background())
	require.NoError(t, execErr)
	require.ErrorIs(t, err3, context.DeadlineExceeded)
	require.Zero(t, slowAsync.genericCalls.Load(), "async fast miss after deadline must not invoke generic LocalStore.Call")

	// 3. Pre-expired ctx with RunLoop schedules onto RunLoop without deadlocking rl.Exec,
	// and nil-executor fast miss after deadline does not fall back to generic LocalStore.Call.
	expiredCtx, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Millisecond))
	defer cancelExpired()
	rl4 := async.NewRunLoop()
	var err4 error
	cli2.SendRequestAsync(expiredCtx, slowAsync.addr, newLocalGetRequest(7), async.NewCallback(rl4, func(_ *tikvrpc.Response, err error) {
		err4 = err
	}))
	_, execErr = rl4.Exec(context.Background())
	require.NoError(t, execErr)
	require.ErrorIs(t, err4, context.DeadlineExceeded)

	ctx5, cancel5 := context.WithTimeout(context.Background(), 8*time.Millisecond)
	defer cancel5()
	var err5 error
	cli2.SendRequestAsync(ctx5, slowAsync.addr, newLocalGetRequest(7), async.NewCallback(nil, func(_ *tikvrpc.Response, err error) {
		err5 = err
	}))
	require.ErrorIs(t, err5, context.DeadlineExceeded)
	require.Zero(t, slowAsync.genericCalls.Load(), "nil-executor async fast miss after deadline must not invoke generic LocalStore.Call")
}

type slowUnavailableGenericLocalStore struct {
	fakeLocalStore
	sleep time.Duration
}

func (s *slowUnavailableGenericLocalStore) Call(_ context.Context, _ []byte, _ *tikvpb.BatchCommandsResponse_Response, _ time.Duration) error {
	if s.sleep > 0 {
		time.Sleep(s.sleep)
	}
	return ErrLocalStoreUnavailable
}

func TestReviewDeadlineAsyncLocalGRPCFallbackReencodesReducedMaxExecMs(t *testing.T) {
	s := &slowUnavailableGenericLocalStore{
		fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 7},
		sleep:          70 * time.Millisecond,
	}
	cli := NewRPCClient(WithLocalStore(s))
	defer cli.Close()

	fakePool := &connPool{
		target: s.addr,
		batchConn: &batchConn{
			batchCommandsCh: make(chan *batchCommandsEntry, 1),
			closed:          make(chan struct{}),
		},
	}
	cli.Lock()
	cli.connPools[s.addr] = fakePool
	cli.Unlock()
	defer func() {
		cli.Lock()
		delete(cli.connPools, s.addr)
		cli.Unlock()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	req := newLocalGetRequest(7)
	req.Context.MaxExecutionDurationMs = 30000

	rl := async.NewRunLoop()
	var gotResp *tikvrpc.Response
	var gotErr error
	cli.SendRequestAsync(ctx, s.addr, req, async.NewCallback(rl, func(resp *tikvrpc.Response, err error) {
		gotResp, gotErr = resp, err
	}))

	var queued *batchCommandsEntry
	select {
	case queued = <-fakePool.batchConn.batchCommandsCh:
	case <-time.After(time.Second):
		t.Fatal("expected fallback entry to be queued on gRPC batchConn")
	}

	enc, ok := queued.req.Cmd.(*encodedBatchCmd)
	require.True(t, ok, "fallback entry.req must be pre-encoded for gRPC batchConn")
	require.NotNil(t, enc.data)
	var decoded tikvpb.BatchCommandsRequest_Request
	require.NoError(t, decoded.Unmarshal(*enc.data))
	releaseEncodedBatchCmd(queued.req)

	gotMaxExecMs := decoded.GetGet().GetContext().GetMaxExecutionDurationMs()
	require.Greater(t, gotMaxExecMs, uint64(0))
	require.LessOrEqual(t, gotMaxExecMs, uint64(145), "gRPC fallback wire MaxExecutionDurationMs must reflect remaining budget after slow local Call")
	require.Equal(t, uint64(30000), req.Context.MaxExecutionDurationMs, "caller req.Context.MaxExecutionDurationMs must stay intact for retries")

	queued.response(&tikvpb.BatchCommandsResponse_Response{
		Cmd: &tikvpb.BatchCommandsResponse_Response_Get{
			Get: &kvrpcpb.GetResponse{Value: []byte("grpc-ok")},
		},
	})
	_, err := rl.Exec(context.Background())
	require.NoError(t, err)
	require.NoError(t, gotErr)
	require.NotNil(t, gotResp)
	require.Equal(t, []byte("grpc-ok"), gotResp.Resp.(*kvrpcpb.GetResponse).GetValue())
}

// A late fallback re-encode reads the request's own payload, never the
// caller's buffers, so every request type is copied before it can outlive the
// caller.
func TestOwnLocalAsyncPayloadCopiesCallerBytes(t *testing.T) {
	keys := [][]byte{[]byte("a"), []byte("bb")}
	bg := tikvrpc.NewRequest(tikvrpc.CmdBatchGet, &kvrpcpb.BatchGetRequest{Keys: keys, Version: 7})
	ownLocalAsyncPayload(bg)
	key := []byte("k")
	get := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: key, Version: 7})
	ownLocalAsyncPayload(get)
	mut := &kvrpcpb.Mutation{Key: []byte("m"), Value: []byte("v")}
	pw := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{Mutations: []*kvrpcpb.Mutation{mut}, PrimaryLock: []byte("m")})
	orig := pw.Req
	ownLocalAsyncPayload(pw)
	require.NotSame(t, orig, pw.Req)

	keys[0][0], keys[1][0], key[0], mut.Key[0] = 'x', 'y', 'z', 'w'
	require.Equal(t, [][]byte{[]byte("a"), []byte("bb")}, bg.BatchGet().Keys)
	require.Equal(t, uint64(7), bg.BatchGet().Version)
	require.Equal(t, []byte("k"), get.Get().Key)
	require.Equal(t, []byte("m"), pw.Prewrite().Mutations[0].Key)
}

type noDeadlineCancelLocalStore struct {
	fakeLocalStore
	entered    chan struct{}
	cancelDone chan struct{}
	mutateDone chan struct{}
}

func (s *noDeadlineCancelLocalStore) Call(ctx context.Context, reqBytes []byte, resp *tikvpb.BatchCommandsResponse_Response, timeout time.Duration) error {
	close(s.entered)
	<-s.cancelDone
	<-s.mutateDone
	resp.Cmd = &tikvpb.BatchCommandsResponse_Response_Prewrite{
		Prewrite: &kvrpcpb.PrewriteResponse{},
	}
	return nil
}

func TestSendRequestAsyncLocalNoDeadlineCancelIsolatesResourceControlContext(t *testing.T) {
	s := &noDeadlineCancelLocalStore{
		fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9},
		entered:        make(chan struct{}),
		cancelDone:     make(chan struct{}),
		mutateDone:     make(chan struct{}),
	}
	cli := NewRPCClient(WithLocalStore(s))
	defer cli.Close()

	req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{
		PrimaryLock:  []byte("k1"),
		StartVersion: 10,
		Mutations:    []*kvrpcpb.Mutation{{Key: []byte("k1"), Value: []byte("v1")}},
	})
	req.Context.Peer = &metapb.Peer{StoreId: 9}
	req.Context.ResourceControlContext = &kvrpcpb.ResourceControlContext{
		ResourceGroupName: "rg",
		OverridePriority:  7,
		Penalty:           &rmpb.Consumption{WriteBytes: 15},
	}

	// Context with cancel ONLY (no deadline): ownLocalAsyncPayload must still
	// isolate reqCopy so Attempt 2 mutating req in place cannot race with worker.
	attempt1Ctx, cancel1 := context.WithCancel(context.Background())
	var workerDone atomic.Bool
	trackedCtx, releaseInitial := WithAsyncTransportCompletion(attempt1Ctx, func() {
		workerDone.Store(true)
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
		t.Fatal("local worker did not enter Call")
	}
	cancel1()
	require.Eventually(t, func() bool { return rl.NumRunnable() == 1 }, time.Second, time.Millisecond)
	_, err := rl.Exec(context.Background())
	require.NoError(t, err)
	require.ErrorIs(t, gotErr, context.Canceled)
	close(s.cancelDone)

	// Concurrently mutate req.Context.ResourceControlContext & mutation key as Attempt 2.
	for i := 0; i < 1000; i++ {
		rc := req.GetResourceControlContext()
		rc.OverridePriority = uint64(50 + i)
		rc.Penalty = &rmpb.Consumption{WriteBytes: float64(100 + i)}
		req.Prewrite().Mutations[0].Key[0] = byte('a' + i%26)
	}
	close(s.mutateDone)
	require.Eventually(t, workerDone.Load, 2*time.Second, time.Millisecond)
}

func TestSendRequestAsyncExpiredContextReturnsEarlyBeforeAttach(t *testing.T) {
	cli := NewRPCClient(WithLocalStore(nil))
	defer cli.Close()

	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{
		Key:     []byte("k-expired"),
		Version: 1,
	})
	req.Context.Peer = &metapb.Peer{StoreId: 99}
	req.Context.MaxExecutionDurationMs = 12345

	expiredCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	rl := async.NewRunLoop()
	var gotErr error
	cli.SendRequestAsync(expiredCtx, "127.0.0.1:1", req, async.NewCallback(rl, func(_ *tikvrpc.Response, err error) {
		gotErr = err
	}))
	require.Equal(t, 1, rl.NumRunnable())
	_, err := rl.Exec(context.Background())
	require.NoError(t, err)
	require.ErrorIs(t, gotErr, context.DeadlineExceeded)
	require.Nil(t, req.Get().Context, "expired SendRequestAsync must return before attachContextWithBudget")
	require.Equal(t, uint64(12345), req.Context.MaxExecutionDurationMs)
}

func TestAuditBatchDeadline(t *testing.T) {
	const addr = "mock-store"
	cli := NewRPCClient()
	defer cli.Close()
	pool := &connPool{target: addr, batchConn: &batchConn{batchCommandsCh: make(chan *batchCommandsEntry, 1), closed: make(chan struct{})}}
	cli.Lock()
	cli.connPools[addr] = pool
	cli.Unlock()
	defer func() { cli.Lock(); delete(cli.connPools, addr); cli.Unlock() }()
	for _, hold := range []bool{false, true} {
		name := "warm"
		if hold {
			name = "pool-lock-held"
		}
		t.Run(name, func(t *testing.T) {
			req := newLocalGetRequest(7)
			parent, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if hold {
				cli.Lock()
			}
			d := time.Now().Add(60 * time.Millisecond)
			ctx := WithOnceAttemptDeadline(parent, d)
			once := ctx.Value(onceAttemptDeadlineKey{}).(*onceAttemptDeadline)
			done := make(chan error, 1)
			go func() { _, e := cli.SendRequest(ctx, addr, req, time.Second); done <- e }()
			if hold {
				for !once.used.Load() && time.Now().Before(d) {
					time.Sleep(time.Millisecond)
				}
				time.Sleep(time.Until(d.Add(30 * time.Millisecond)))
				cli.Unlock()
			}
			var err error
			select {
			case entry := <-pool.batchConn.batchCommandsCh:
				_, hasDeadline := entry.ctx.Deadline()
				dl, _ := entry.ctx.Deadline()
				var pb tikvpb.BatchCommandsRequest_Request
				if enc, ok := entry.req.Cmd.(*encodedBatchCmd); ok && enc.data != nil {
					require.NoError(t, pb.Unmarshal(*enc.data))
					releaseEncodedBatchCmd(entry.req)
				}
				t.Logf("elapsedPastAttempt=%v entryDeadlineMinusAttempt=%v entryHasDeadline=%v wireMS=%d", time.Since(d).Round(time.Millisecond), dl.Sub(d).Round(time.Millisecond), hasDeadline, pb.GetGet().GetContext().GetMaxExecutionDurationMs())
				time.Sleep(3 * time.Millisecond)
				entry.response(&tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_Get{Get: &kvrpcpb.GetResponse{Value: []byte("ok")}}})
				err = <-done
			case err = <-done:
				select {
				case entry := <-pool.batchConn.batchCommandsCh:
					releaseEncodedBatchCmd(entry.req)
				default:
				}
			}
			t.Logf("result=%v elapsedPastAttempt=%v parent=%v", err, time.Since(d).Round(time.Millisecond), parent.Err())
			if hold {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestAuditAsyncBatchWireBudgetAfterPoolLock(t *testing.T) {
	const addr = "mock-store"
	cli := NewRPCClient()
	defer cli.Close()
	pool := &connPool{target: addr, batchConn: &batchConn{batchCommandsCh: make(chan *batchCommandsEntry, 1), closed: make(chan struct{})}}
	cli.Lock()
	cli.connPools[addr] = pool
	cli.Unlock()
	defer func() { cli.Lock(); delete(cli.connPools, addr); cli.Unlock() }()
	for _, hold := range []time.Duration{0, 90 * time.Millisecond, 230 * time.Millisecond} {
		t.Run(hold.String(), func(t *testing.T) {
			req := newLocalGetRequest(7)
			cli.Lock()
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			d, _ := ctx.Deadline()
			rl := async.NewRunLoop()
			var gotErr error
			done := make(chan struct{})
			go func() {
				cli.SendRequestAsync(ctx, addr, req, async.NewCallback(rl, func(_ *tikvrpc.Response, e error) { gotErr = e }))
				close(done)
			}()
			time.Sleep(hold)
			cli.Unlock()
			<-done
			var wireMS uint64
			var remaining int64
			select {
			case entry := <-pool.batchConn.batchCommandsCh:
				remaining = time.Until(d).Milliseconds()
				var pb tikvpb.BatchCommandsRequest_Request
				enc := entry.req.Cmd.(*encodedBatchCmd)
				require.NoError(t, pb.Unmarshal(*enc.data))
				releaseEncodedBatchCmd(entry.req)
				wireMS = pb.GetGet().GetContext().GetMaxExecutionDurationMs()
				entry.response(&tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_Get{Get: &kvrpcpb.GetResponse{Value: []byte("ok")}}})
			default:
			}
			_, err := rl.Exec(context.Background())
			require.NoError(t, err)
			t.Logf("held=%v remaining_ms=%d wire_ms=%d result=%v", hold, remaining, wireMS, gotErr)
			if hold > 200*time.Millisecond {
				require.ErrorIs(t, gotErr, context.DeadlineExceeded)
				require.Zero(t, wireMS)
			} else {
				require.NoError(t, gotErr)
				require.Positive(t, wireMS)
				require.LessOrEqual(t, int64(wireMS), remaining+15)
			}
		})
	}
}


func drainRunLoopUntilCallback(t *testing.T, rl *async.RunLoop, done <-chan struct{}) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		select {
		case <-done:
			return
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for async callback")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		_, _ = rl.Exec(ctx)
		cancel()
	}
}

type auditFallbackGenericLocalStore struct {
	fakeLocalStore
	enteredOnce sync.Once
	entered     chan struct{}
}

func (s *auditFallbackGenericLocalStore) Call(context.Context, []byte, *tikvpb.BatchCommandsResponse_Response, time.Duration) error {
	s.enteredOnce.Do(func() { close(s.entered) })
	return ErrLocalStoreUnavailable
}

type auditFallbackFastLocalStore struct {
	*auditFallbackGenericLocalStore
	LocalFastSyncStore
}

func (s *auditFallbackFastLocalStore) CallGetSync(context.Context, *kvrpcpb.Context, *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, bool, error) {
	return nil, false, nil
}

func TestAuditLocalAsyncFallbackWireBudgetAfterPoolLock(t *testing.T) {
	const addr = "mock-store"
	for _, fast := range []bool{false, true} {
		for _, hold := range []time.Duration{0, 90 * time.Millisecond, 230 * time.Millisecond} {
			t.Run(fmt.Sprintf("fast=%v/hold=%v", fast, hold), func(t *testing.T) {
				local := &auditFallbackGenericLocalStore{
					fakeLocalStore: fakeLocalStore{addr: addr, storeID: 7},
					entered:        make(chan struct{}),
				}
				var ls LocalStore = local
				if fast {
					ls = &auditFallbackFastLocalStore{auditFallbackGenericLocalStore: local}
				}
				cli := NewRPCClient(WithLocalStore(ls))
				defer cli.Close()
				pool := &connPool{target: addr, batchConn: &batchConn{batchCommandsCh: make(chan *batchCommandsEntry, 1), closed: make(chan struct{})}}
				cli.Lock()
				cli.connPools[addr] = pool
				cli.Unlock()
				defer func() { cli.Lock(); delete(cli.connPools, addr); cli.Unlock() }()

				req := newLocalGetRequest(7)
				req.Context.MaxExecutionDurationMs = 30000
				cli.Lock()
				ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				defer cancel()
				d, _ := ctx.Deadline()
				rl := async.NewRunLoop()
				var gotErr error
				gotCb := make(chan struct{})
				cli.SendRequestAsync(ctx, addr, req, async.NewCallback(rl, func(_ *tikvrpc.Response, err error) {
					gotErr = err
					close(gotCb)
				}))
				select {
				case <-local.entered:
					time.Sleep(hold)
					cli.Unlock()
				case <-time.After(time.Second):
					cli.Unlock()
					t.Fatal("local worker not entered")
				}

				if hold > 200*time.Millisecond {
					drainRunLoopUntilCallback(t, rl, gotCb)
					require.ErrorIs(t, gotErr, context.DeadlineExceeded)
					require.Equal(t, uint64(30000), req.Context.MaxExecutionDurationMs)
					select {
					case entry := <-pool.batchConn.batchCommandsCh:
						releaseEncodedBatchCmd(entry.req)
						t.Fatal("expired fallback must not enqueue onto batchCommandsCh")
					default:
					}
					return
				}

				var entry *batchCommandsEntry
				select {
				case entry = <-pool.batchConn.batchCommandsCh:
				case <-ctx.Done():
					t.Fatal("fallback missing")
				}
				remaining := time.Until(d).Milliseconds()
				var pb tikvpb.BatchCommandsRequest_Request
				enc := entry.req.Cmd.(*encodedBatchCmd)
				require.NoError(t, pb.Unmarshal(*enc.data))
				releaseEncodedBatchCmd(entry.req)
				wire := pb.GetGet().GetContext().GetMaxExecutionDurationMs()
				entry.response(&tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_Get{Get: &kvrpcpb.GetResponse{Value: []byte("ok")}}})
				drainRunLoopUntilCallback(t, rl, gotCb)
				require.NoError(t, gotErr)
				require.Equal(t, uint64(30000), req.Context.MaxExecutionDurationMs)
				require.Positive(t, wire)
				require.LessOrEqual(t, int64(wire), remaining+15)
			})
		}
	}
}
