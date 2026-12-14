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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/stretchr/testify/require"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/apicodec"
	"github.com/tikv/client-go/v2/metrics"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util/async"
)

type fakeLocalStore struct {
	addr        string
	storeID     uint64
	unavailable atomic.Bool
	calls       atomic.Int64
}

func (s *fakeLocalStore) IsLocal(addr string, storeID uint64) bool {
	return addr == s.addr || (storeID != 0 && storeID == s.storeID)
}

func (s *fakeLocalStore) Call(_ context.Context, req []byte, resp *tikvpb.BatchCommandsResponse_Response, _ time.Duration) error {
	if s.unavailable.Load() {
		return ErrLocalStoreUnavailable
	}
	s.calls.Add(1)
	decoded := &tikvpb.BatchCommandsRequest_Request{}
	if err := decoded.Unmarshal(req); err != nil {
		return err
	}
	get := decoded.GetGet()
	resp.Cmd = &tikvpb.BatchCommandsResponse_Response_Get{
		Get: &kvrpcpb.GetResponse{Value: append([]byte("v-"), get.GetKey()...)},
	}
	return nil
}

func newLocalGetRequest(storeID uint64) *tikvrpc.Request {
	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("k1"), Version: 10})
	req.Context.Peer = &metapb.Peer{StoreId: storeID}
	return req
}

func TestLocalStoreServesSyncRequest(t *testing.T) {
	store := &fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}
	cli := NewRPCClient(WithLocalStore(store))
	defer cli.Close()

	resp, err := cli.SendRequest(context.Background(), "127.0.0.1:1", newLocalGetRequest(7), time.Second)
	require.NoError(t, err)
	require.Equal(t, []byte("v-k1"), resp.Resp.(*kvrpcpb.GetResponse).GetValue())
	require.EqualValues(t, 1, store.calls.Load())
}

func TestLocalStoreMatchesByStoreID(t *testing.T) {
	store := &fakeLocalStore{addr: "unused:1", storeID: 7}
	cli := NewRPCClient(WithLocalStore(store))
	defer cli.Close()

	resp, err := cli.SendRequest(context.Background(), "127.0.0.1:2", newLocalGetRequest(7), time.Second)
	require.NoError(t, err)
	require.Equal(t, []byte("v-k1"), resp.Resp.(*kvrpcpb.GetResponse).GetValue())
}

func TestLocalStoreSkipsForwardedAndTiFlash(t *testing.T) {
	store := &fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}
	cli := NewRPCClient(WithLocalStore(store))
	defer cli.Close()

	forwarded := newLocalGetRequest(7)
	forwarded.ForwardedHost = "127.0.0.1:3"
	require.Nil(t, cli.localStoreFor("127.0.0.1:1", forwarded))

	tiflash := newLocalGetRequest(7)
	tiflash.StoreTp = tikvrpc.TiFlash
	require.Nil(t, cli.localStoreFor("127.0.0.1:1", tiflash))

	require.NotNil(t, cli.localStoreFor("127.0.0.1:1", newLocalGetRequest(7)))
}

func TestLocalStoreFallbackKeepsRequestEncoded(t *testing.T) {
	store := &fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}
	store.unavailable.Store(true)

	batchReq := newLocalGetRequest(7).ToBatchCommandsRequest()
	_, fallback, err := sendLocalRequest(context.Background(), store, batchReq, tikvrpc.CmdGet, time.Second)
	require.NoError(t, err)
	require.True(t, fallback)
	encoded, ok := batchReq.Cmd.(*encodedBatchCmd)
	require.True(t, ok)
	require.NotNil(t, encoded.data, "fallback must leave the payload for the gRPC path")

	store.unavailable.Store(false)
	resp, fallback, err := sendLocalRequest(context.Background(), store, batchReq, tikvrpc.CmdGet, time.Second)
	require.NoError(t, err)
	require.False(t, fallback)
	require.Equal(t, []byte("v-k1"), resp.Resp.(*kvrpcpb.GetResponse).GetValue())
	require.Nil(t, encoded.data, "payload is returned to the pool after a local call")
}

func TestDefaultLocalStore(t *testing.T) {
	store := &fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}
	SetDefaultLocalStore(store)
	defer SetDefaultLocalStore(nil)

	cli := NewRPCClient()
	defer cli.Close()
	require.NotNil(t, cli.localStoreFor("127.0.0.1:1", newLocalGetRequest(7)))

	// An explicit nil option disables the default.
	cli2 := NewRPCClient(WithLocalStore(nil))
	defer cli2.Close()
	require.Nil(t, cli2.localStoreFor("127.0.0.1:1", newLocalGetRequest(7)))
}

func TestLocalStoreServesAsyncRequest(t *testing.T) {
	store := &fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}
	cli := NewRPCClient(WithLocalStore(store))
	defer cli.Close()

	rl := async.NewRunLoop()
	done := make(chan struct{})
	var (
		gotResp *tikvrpc.Response
		gotErr  error
	)
	cb := async.NewCallback(rl, func(resp *tikvrpc.Response, err error) {
		gotResp, gotErr = resp, err
		close(done)
	})
	cli.SendRequestAsync(context.Background(), "127.0.0.1:1", newLocalGetRequest(7), cb)
	for {
		select {
		case <-done:
			require.NoError(t, gotErr)
			require.Equal(t, []byte("v-k1"), gotResp.Resp.(*kvrpcpb.GetResponse).GetValue())
			return
		default:
			_, err := rl.Exec(context.Background())
			require.NoError(t, err)
		}
	}
}

// markPoolIdle creates the gRPC pool for addr and marks its batch connection
// idle, as the idle detector does after idleTimeout without gRPC traffic.
func markPoolIdle(t *testing.T, cli *RPCClient, addr string) {
	pool, err := cli.getConnPool(addr, true)
	require.NoError(t, err)
	atomic.StoreUint32(&pool.batchConn.idle, 1)
	_, err = cli.getConnPool(addr, true)
	require.ErrorContains(t, err, "rpcClient is idle")
}

// Local requests never use the batch connection, so it goes idle every
// idleTimeout under any load; that must not fail them.
func TestLocalStoreIgnoresIdleGRPCPool(t *testing.T) {
	store := &fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}
	cli := NewRPCClient(WithLocalStore(store))
	defer cli.Close()
	markPoolIdle(t, cli, "127.0.0.1:1")

	resp, err := cli.SendRequest(context.Background(), "127.0.0.1:1", newLocalGetRequest(7), time.Second)
	require.NoError(t, err)
	require.Equal(t, []byte("v-k1"), resp.Resp.(*kvrpcpb.GetResponse).GetValue())

	rl := async.NewRunLoop()
	done := make(chan struct{})
	var (
		gotResp *tikvrpc.Response
		gotErr  error
	)
	cli.SendRequestAsync(context.Background(), "127.0.0.1:1", newLocalGetRequest(7), async.NewCallback(rl, func(resp *tikvrpc.Response, err error) {
		gotResp, gotErr = resp, err
		close(done)
	}))
	for {
		select {
		case <-done:
			require.NoError(t, gotErr)
			require.Equal(t, []byte("v-k1"), gotResp.Resp.(*kvrpcpb.GetResponse).GetValue())
			require.EqualValues(t, 2, store.calls.Load())
			return
		default:
			_, err := rl.Exec(context.Background())
			require.NoError(t, err)
		}
	}
}

// A local client that never falls back does not open gRPC connections to
// its own store.
func TestLocalStoreDoesNotDialGRPC(t *testing.T) {
	store := &fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}
	cli := NewRPCClient(WithLocalStore(store))
	defer cli.Close()

	_, err := cli.SendRequest(context.Background(), "127.0.0.1:1", newLocalGetRequest(7), time.Second)
	require.NoError(t, err)
	cli.RLock()
	defer cli.RUnlock()
	require.Empty(t, cli.connPools)
}

type reportingLocalStore struct {
	fakeLocalStore
	asked atomic.Int64
}

func (s *reportingLocalStore) HealthFeedback() (*kvrpcpb.HealthFeedback, time.Duration, error) {
	n := s.asked.Add(1)
	return &kvrpcpb.HealthFeedback{StoreId: s.storeID, FeedbackSeqNo: uint64(n), SlowScore: 7}, time.Hour, nil
}

type feedbackRecorder struct {
	mu  sync.Mutex
	got []*kvrpcpb.HealthFeedback
}

func (r *feedbackRecorder) OnHealthFeedback(f *kvrpcpb.HealthFeedback) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, f)
}

// The local store's health feedback reaches the event listener, at most once
// per interval it asks for.
func TestLocalStoreHealthFeedback(t *testing.T) {
	store := &reportingLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}}
	cli := NewRPCClient(WithLocalStore(store))
	defer cli.Close()
	rec := &feedbackRecorder{}
	cli.SetEventListener(rec)

	for range 5 {
		_, err := cli.SendRequest(context.Background(), "127.0.0.1:1", newLocalGetRequest(7), time.Second)
		require.NoError(t, err)
	}
	require.EqualValues(t, 1, store.asked.Load())

	// An explicit request is answered at once.
	req := tikvrpc.NewRequest(tikvrpc.CmdGetHealthFeedback, &kvrpcpb.GetHealthFeedbackRequest{})
	req.Context.Peer = &metapb.Peer{StoreId: 7}
	_, err := cli.SendRequest(context.Background(), "127.0.0.1:1", req, time.Second)
	require.NoError(t, err)
	require.EqualValues(t, 2, store.asked.Load())

	rec.mu.Lock()
	defer rec.mu.Unlock()
	require.Len(t, rec.got, 2)
	require.EqualValues(t, 7, rec.got[0].GetSlowScore())
	require.EqualValues(t, 7, rec.got[0].GetStoreId())
}

type errorLocalStore struct {
	fakeLocalStore
	callFn func(ctx context.Context, req []byte, resp *tikvpb.BatchCommandsResponse_Response, timeout time.Duration) error
}

func (s *errorLocalStore) Call(ctx context.Context, req []byte, resp *tikvpb.BatchCommandsResponse_Response, timeout time.Duration) error {
	if s.callFn != nil {
		return s.callFn(ctx, req, resp, timeout)
	}
	return s.fakeLocalStore.Call(ctx, req, resp, timeout)
}

func TestLocalStoreRejectsAfterClose(t *testing.T) {
	store := &fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}
	cli := NewRPCClient(WithLocalStore(store))
	require.NoError(t, cli.Close())

	_, err := cli.SendRequest(context.Background(), "127.0.0.1:1", newLocalGetRequest(7), time.Second)
	require.ErrorContains(t, err, "rpcClient is closed")
	require.EqualValues(t, 0, store.calls.Load())

	rl := async.NewRunLoop()
	var gotErr error
	done := make(chan struct{})
	cli.SendRequestAsync(context.Background(), "127.0.0.1:1", newLocalGetRequest(7), async.NewCallback(rl, func(_ *tikvrpc.Response, err error) {
		gotErr = err
		close(done)
	}))
	for {
		select {
		case <-done:
			require.ErrorContains(t, gotErr, "rpcClient is closed")
			require.EqualValues(t, 0, store.calls.Load())
			return
		default:
			_, err := rl.Exec(context.Background())
			require.NoError(t, err)
		}
	}
}

func TestLocalStoreAsyncCancelAndErrorRaceFree(t *testing.T) {
	for range 200 {
		store := &errorLocalStore{
			fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 7},
			callFn: func(ctx context.Context, _ []byte, _ *tikvpb.BatchCommandsResponse_Response, _ time.Duration) error {
				// Return error concurrently with context cancellation.
				return context.DeadlineExceeded
			},
		}
		cli := NewRPCClient(WithLocalStore(store))
		ctx, cancel := context.WithCancel(context.Background())
		rl := async.NewRunLoop()
		done := make(chan struct{})
		cli.SendRequestAsync(ctx, "127.0.0.1:1", newLocalGetRequest(7), async.NewCallback(rl, func(_ *tikvrpc.Response, _ error) {
			close(done)
		}))
		cancel()
		for {
			select {
			case <-done:
				goto next
			default:
				_, err := rl.Exec(context.Background())
				require.NoError(t, err)
			}
		}
	next:
		_ = cli.Close()
	}

	// Pre-canceled context must not race on stop callback registration.
	store := &fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}
	cli := NewRPCClient(WithLocalStore(store))
	defer cli.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rl := async.NewRunLoop()
	var gotErr error
	done := make(chan struct{})
	cli.SendRequestAsync(ctx, "127.0.0.1:1", newLocalGetRequest(7), async.NewCallback(rl, func(_ *tikvrpc.Response, err error) {
		gotErr = err
		close(done)
	}))
	for {
		select {
		case <-done:
			require.ErrorIs(t, gotErr, context.Canceled)
			require.EqualValues(t, 0, store.calls.Load())
			return
		default:
			_, err := rl.Exec(context.Background())
			require.NoError(t, err)
		}
	}
}

type feedbackResponseLocalStore struct {
	reportingLocalStore
}

func (s *feedbackResponseLocalStore) Call(_ context.Context, _ []byte, resp *tikvpb.BatchCommandsResponse_Response, _ time.Duration) error {
	resp.Cmd = &tikvpb.BatchCommandsResponse_Response_GetHealthFeedback{
		GetHealthFeedback: &kvrpcpb.GetHealthFeedbackResponse{
			HealthFeedback: &kvrpcpb.HealthFeedback{StoreId: s.storeID, FeedbackSeqNo: 42, SlowScore: 9},
		},
	}
	return nil
}

func TestLocalStoreHealthFeedbackUsesResponseWithoutDoubleFetch(t *testing.T) {
	store := &feedbackResponseLocalStore{
		reportingLocalStore: reportingLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}},
	}
	cli := NewRPCClient(WithLocalStore(store))
	defer cli.Close()
	rec := &feedbackRecorder{}
	cli.SetEventListener(rec)

	req := tikvrpc.NewRequest(tikvrpc.CmdGetHealthFeedback, &kvrpcpb.GetHealthFeedbackRequest{})
	req.Context.Peer = &metapb.Peer{StoreId: 7}
	_, err := cli.SendRequest(context.Background(), "127.0.0.1:1", req, time.Second)
	require.NoError(t, err)
	require.EqualValues(t, 0, store.asked.Load(), "must use attached HealthFeedback without extra FFI call")
	rec.mu.Lock()
	defer rec.mu.Unlock()
	require.Len(t, rec.got, 1)
	require.EqualValues(t, 42, rec.got[0].GetFeedbackSeqNo())
	require.EqualValues(t, 9, rec.got[0].GetSlowScore())
}

type fastAsyncLocalStore struct {
	fakeLocalStore
	fastGetCalls       atomic.Int32
	fastBatchGetCalls  atomic.Int32
	fastPessLockCalls  atomic.Int32
	fastCopCalls       atomic.Int32
	lastMaxExecMs      atomic.Uint64
	lastAPIVersion     atomic.Int32
	lastKeyspaceID     atomic.Uint32
	lastHasKeyspaceID  atomic.Bool
	lastKeyspaceName   atomic.Value
	fallbackFast       atomic.Bool
	unavailableFast    atomic.Bool
	returnNilTypedResp atomic.Bool
	unhandledErr       atomic.Pointer[error]
	callErr            atomic.Pointer[error]
	copRespOverride    atomic.Pointer[coprocessor.Response]
}

func (s *fastAsyncLocalStore) Call(ctx context.Context, req []byte, resp *tikvpb.BatchCommandsResponse_Response, timeout time.Duration) error {
	if ep := s.callErr.Load(); ep != nil {
		return *ep
	}
	return s.fakeLocalStore.Call(ctx, req, resp, timeout)
}

func (s *fastAsyncLocalStore) recordFastCtx(reqCtx *kvrpcpb.Context) {
	if reqCtx == nil {
		return
	}
	s.lastMaxExecMs.Store(reqCtx.MaxExecutionDurationMs)
	s.lastAPIVersion.Store(int32(reqCtx.ApiVersion))
	if ks, ok := reqCtx.Keyspace.(*kvrpcpb.Context_KeyspaceId); ok && ks != nil {
		s.lastHasKeyspaceID.Store(true)
		s.lastKeyspaceID.Store(ks.KeyspaceId)
	} else {
		s.lastHasKeyspaceID.Store(false)
		s.lastKeyspaceID.Store(0)
	}
	s.lastKeyspaceName.Store(reqCtx.KeyspaceName)
}

func (s *fastAsyncLocalStore) CallGetSync(_ context.Context, reqCtx *kvrpcpb.Context, req *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, bool, error) {
	s.fastGetCalls.Add(1)
	s.recordFastCtx(reqCtx)
	if ep := s.unhandledErr.Load(); ep != nil {
		return nil, false, *ep
	}
	if s.unavailableFast.Load() {
		return nil, true, ErrLocalStoreUnavailable
	}
	if s.fallbackFast.Load() {
		return nil, false, nil
	}
	if s.returnNilTypedResp.Load() {
		return nil, true, nil
	}
	return &kvrpcpb.GetResponse{Value: append([]byte("get:"), req.Key...)}, true, nil
}

func (s *fastAsyncLocalStore) CallBatchGetSync(_ context.Context, _ *kvrpcpb.Context, req *kvrpcpb.BatchGetRequest) (*kvrpcpb.BatchGetResponse, bool, error) {
	s.fastBatchGetCalls.Add(1)
	if s.unavailableFast.Load() {
		return nil, true, ErrLocalStoreUnavailable
	}
	if s.fallbackFast.Load() {
		return nil, false, nil
	}
	if s.returnNilTypedResp.Load() {
		return nil, true, nil
	}
	pairs := make([]*kvrpcpb.KvPair, 0, len(req.Keys))
	for _, k := range req.Keys {
		pairs = append(pairs, &kvrpcpb.KvPair{Key: k, Value: append([]byte("v:"), k...)})
	}
	return &kvrpcpb.BatchGetResponse{Pairs: pairs}, true, nil
}

func (s *fastAsyncLocalStore) CallPessimisticLockSync(_ context.Context, _ *kvrpcpb.Context, _ *kvrpcpb.PessimisticLockRequest) (*kvrpcpb.PessimisticLockResponse, bool, error) {
	s.fastPessLockCalls.Add(1)
	if s.unavailableFast.Load() {
		return nil, true, ErrLocalStoreUnavailable
	}
	if s.fallbackFast.Load() {
		return nil, false, nil
	}
	if s.returnNilTypedResp.Load() {
		return nil, true, nil
	}
	return &kvrpcpb.PessimisticLockResponse{Values: [][]byte{[]byte("locked")}}, true, nil
}

func (s *fastAsyncLocalStore) CallCopSync(_ context.Context, reqCtx *kvrpcpb.Context, _ *coprocessor.Request) (*coprocessor.Response, bool, error) {
	s.fastCopCalls.Add(1)
	s.recordFastCtx(reqCtx)
	if s.unavailableFast.Load() {
		return nil, true, ErrLocalStoreUnavailable
	}
	if s.fallbackFast.Load() {
		return nil, false, nil
	}
	if s.returnNilTypedResp.Load() {
		return nil, true, nil
	}
	if override := s.copRespOverride.Load(); override != nil {
		cp := *override
		if override.Range != nil {
			r := *override.Range
			cp.Range = &r
		}
		return &cp, true, nil
	}
	return &coprocessor.Response{Data: []byte("cop-data")}, true, nil
}

func TestSendRequestAsyncLocalFastBatchGet(t *testing.T) {
	store := &fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9}}
	cli := NewRPCClient(WithLocalStore(store))
	defer cli.Close()

	runloop := async.NewRunLoop()
	req := tikvrpc.NewRequest(tikvrpc.CmdBatchGet, &kvrpcpb.BatchGetRequest{
		Keys:    [][]byte{[]byte("k1"), []byte("k2")},
		Version: 42,
	})
	req.Context.Peer = &metapb.Peer{StoreId: 9}

	var (
		gotResp *tikvrpc.Response
		gotErr  error
		done    bool
	)
	cli.SendRequestAsync(context.Background(), "127.0.0.1:1", req, async.NewCallback(runloop, func(r *tikvrpc.Response, err error) {
		gotResp = r
		gotErr = err
		done = true
	}))
	// Callback must be scheduled on runloop (not invoked inline before Exec) so
	// standard `SendRequestAsync(...); runloop.Exec(ctx)` callers do not deadlock.
	require.False(t, done)
	n, err := runloop.Exec(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.True(t, done)
	require.NoError(t, gotErr)
	require.EqualValues(t, 1, store.fastBatchGetCalls.Load())
	require.EqualValues(t, 0, store.calls.Load())
	require.Len(t, gotResp.Resp.(*kvrpcpb.BatchGetResponse).Pairs, 2)
	require.Equal(t, []byte("v:k1"), gotResp.Resp.(*kvrpcpb.BatchGetResponse).Pairs[0].Value)
}

func TestSendRequestLocalFastAllCmdsAndEdgeCases(t *testing.T) {
	store := &fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9}}
	cli := NewRPCClient(WithLocalStore(store))
	defer cli.Close()

	// Happy path: Get, PessimisticLock, Cop.
	getReq := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("a")})
	getReq.Context.Peer = &metapb.Peer{StoreId: 9}
	resp, err := cli.SendRequest(context.Background(), "127.0.0.1:1", getReq, time.Second)
	require.NoError(t, err)
	require.Equal(t, []byte("get:a"), resp.Resp.(*kvrpcpb.GetResponse).Value)
	require.EqualValues(t, 1, store.fastGetCalls.Load())
	require.EqualValues(t, 0, store.calls.Load())

	lockReq := tikvrpc.NewRequest(tikvrpc.CmdPessimisticLock, &kvrpcpb.PessimisticLockRequest{})
	lockReq.Context.Peer = &metapb.Peer{StoreId: 9}
	resp, err = cli.SendRequest(context.Background(), "127.0.0.1:1", lockReq, time.Second)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("locked")}, resp.Resp.(*kvrpcpb.PessimisticLockResponse).Values)
	require.EqualValues(t, 1, store.fastPessLockCalls.Load())

	copReq := tikvrpc.NewRequest(tikvrpc.CmdCop, &coprocessor.Request{Tp: 103})
	copReq.Context.Peer = &metapb.Peer{StoreId: 9}
	resp, err = cli.SendRequest(context.Background(), "127.0.0.1:1", copReq, time.Second)
	require.NoError(t, err)
	require.Equal(t, []byte("cop-data"), []byte(resp.Resp.(*coprocessor.Response).Data))
	require.EqualValues(t, 1, store.fastCopCalls.Load())

	// Typed-nil response from fast store must return ErrBodyMissing instead of
	// wrapping a typed nil into a non-nil interface.
	store.returnNilTypedResp.Store(true)
	_, err = cli.SendRequest(context.Background(), "127.0.0.1:1", getReq, time.Second)
	require.ErrorIs(t, err, tikverr.ErrBodyMissing)
	_, err = cli.SendRequest(context.Background(), "127.0.0.1:1", copReq, time.Second)
	require.ErrorIs(t, err, tikverr.ErrBodyMissing)
	store.returnNilTypedResp.Store(false)

	// Canceled context must fail immediately without calling the store.
	prevGetCalls := store.fastGetCalls.Load()
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = cli.SendRequest(canceledCtx, "127.0.0.1:1", getReq, time.Second)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, prevGetCalls, store.fastGetCalls.Load())

	// handled == false falls back to local protobuf path (store.Call).
	store.fallbackFast.Store(true)
	resp, err = cli.SendRequest(context.Background(), "127.0.0.1:1", getReq, time.Second)
	require.NoError(t, err)
	require.EqualValues(t, 1, store.calls.Load())
	require.Equal(t, []byte("v-a"), resp.Resp.(*kvrpcpb.GetResponse).Value)
	store.fallbackFast.Store(false)

	// ErrLocalStoreUnavailable must bypass local protobuf retry (store.calls stays unchanged)
	// and fall straight through to gRPC (which fails on closed port 127.0.0.1:1).
	store.unavailableFast.Store(true)
	prevCalls := store.calls.Load()
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer shortCancel()
	_, err = cli.SendRequest(shortCtx, "127.0.0.1:1", getReq, 50*time.Millisecond)
	require.Error(t, err)
	require.Equal(t, prevCalls, store.calls.Load())
	store.unavailableFast.Store(false)
}

func TestSendRequestLocalFastTimeoutUnhandledErrAndAsyncEdges(t *testing.T) {
	store := &fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9}}
	cli := NewRPCClient(WithLocalStore(store))
	defer cli.Close()

	// Compile-time check that exported interfaces are satisfied.
	var _ LocalFastSyncStore = store
	var _ LocalFastCopSyncStore = store

	// 1. Unary timeout <= 0 must return DeadlineExceeded without touching the store.
	getReq := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("t")})
	getReq.Context.Peer = &metapb.Peer{StoreId: 9}
	_, err := cli.SendRequest(context.Background(), "127.0.0.1:1", getReq, 0)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, err = cli.SendRequest(context.Background(), "127.0.0.1:1", getReq, -5*time.Millisecond)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.EqualValues(t, 0, store.fastGetCalls.Load())
	require.EqualValues(t, 0, store.calls.Load())

	// 2. Positive timeout clamps reqCtx.MaxExecutionDurationMs without mutating req.Context.
	getReq.Context.MaxExecutionDurationMs = 60000
	resp, err := cli.SendRequest(context.Background(), "127.0.0.1:1", getReq, 25*time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, []byte("get:t"), resp.Resp.(*kvrpcpb.GetResponse).Value)
	require.EqualValues(t, 25, store.lastMaxExecMs.Load())
	require.EqualValues(t, 60000, getReq.Context.MaxExecutionDurationMs)

	// 3. (!handled, err != nil) must propagate err directly without falling back to LocalStore.Call.
	boom := errors.New("partial failure")
	store.unhandledErr.Store(&boom)
	prevCalls := store.calls.Load()
	_, err = cli.SendRequest(context.Background(), "127.0.0.1:1", getReq, time.Second)
	require.ErrorIs(t, err, boom)
	require.Equal(t, prevCalls, store.calls.Load())
	store.unhandledErr.Store(nil)

	// 4. LocalStore.Call error propagation when fast path misses.
	store.fallbackFast.Store(true)
	callBoom := errors.New("call boom")
	store.callErr.Store(&callBoom)
	_, err = cli.SendRequest(context.Background(), "127.0.0.1:1", getReq, time.Second)
	require.ErrorIs(t, err, callBoom)
	store.callErr.Store(nil)
	store.fallbackFast.Store(false)

	// 5. SendRequestAsync with nil executor invokes callback directly on fast path.
	bgReq := tikvrpc.NewRequest(tikvrpc.CmdBatchGet, &kvrpcpb.BatchGetRequest{Keys: [][]byte{[]byte("k1")}})
	bgReq.Context.Peer = &metapb.Peer{StoreId: 9}
	var gotResp *tikvrpc.Response
	var gotErr error
	done := false
	cli.SendRequestAsync(context.Background(), "127.0.0.1:1", bgReq, async.NewCallback(nil, func(r *tikvrpc.Response, err error) {
		gotResp, gotErr, done = r, err, true
	}))
	require.True(t, done)
	require.NoError(t, gotErr)
	require.Len(t, gotResp.Resp.(*kvrpcpb.BatchGetResponse).Pairs, 1)

	// 6. SendRequestAsync falls back to sendRequestAsyncLocal when handled == false.
	store.fallbackFast.Store(true)
	rl := async.NewRunLoop()
	var fallbackErr error
	fallbackDone := false
	asyncGet := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("a")})
	asyncGet.Context.Peer = &metapb.Peer{StoreId: 9}
	cli.SendRequestAsync(context.Background(), "127.0.0.1:1", asyncGet, async.NewCallback(rl, func(r *tikvrpc.Response, err error) {
		if err == nil && string(r.Resp.(*kvrpcpb.GetResponse).Value) != "v-a" {
			err = errors.New("unexpected value")
		}
		fallbackErr = err
		fallbackDone = true
	}))
	ctxRun, cancelRun := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelRun()
	_, err = rl.Exec(ctxRun)
	require.NoError(t, err)
	require.True(t, fallbackDone)
	require.NoError(t, fallbackErr)
	store.fallbackFast.Store(false)

	// 7. Metric cache refreshes when metrics.InitMetrics replaces global Vec pointers.
	mGetBefore := getLocalCmdMetric(tikvrpc.CmdGet)
	mCopBefore := getLocalCmdMetric(tikvrpc.CmdCop)
	oldCounter := metrics.TiKVLocalRequestCounter
	oldDur := metrics.TiKVLocalRequestDuration
	metrics.InitMetrics("test_local_refresh", "client_go")
	mGetAfter := getLocalCmdMetric(tikvrpc.CmdGet)
	mCopAfter := getLocalCmdMetric(tikvrpc.CmdCop)
	require.NotSame(t, mGetBefore, mGetAfter)
	require.NotSame(t, mCopBefore, mCopAfter)
	require.Same(t, metrics.TiKVLocalRequestCounter, mGetAfter.counterVec)
	require.Same(t, metrics.TiKVLocalRequestCounter, mCopAfter.counterVec)
	metrics.TiKVLocalRequestCounter = oldCounter
	metrics.TiKVLocalRequestDuration = oldDur
	require.Same(t, oldCounter, getLocalCmdMetric(tikvrpc.CmdGet).counterVec)
	require.Same(t, oldCounter, getLocalCmdMetric(tikvrpc.CmdCop).counterVec)
}

func TestWithSkipOnceLocalFastGet(t *testing.T) {
	store := &fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9}}
	cli := NewRPCClient(WithLocalStore(store))
	defer cli.Close()

	ctx := WithSkipOnceLocalFastGet(context.Background())

	// Non-Get commands must NOT consume the one-shot CmdGet skip token.
	bgReq := tikvrpc.NewRequest(tikvrpc.CmdBatchGet, &kvrpcpb.BatchGetRequest{Keys: [][]byte{[]byte("k1")}})
	bgReq.Context.Peer = &metapb.Peer{StoreId: 9}
	_, err := cli.SendRequest(ctx, "127.0.0.1:1", bgReq, time.Second)
	require.NoError(t, err)
	require.EqualValues(t, 1, store.fastBatchGetCalls.Load())

	// First CmdGet skips CallGetSync and goes directly to LocalStore.Call.
	getReq := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("a")})
	getReq.Context.Peer = &metapb.Peer{StoreId: 9}
	resp, err := cli.SendRequest(ctx, "127.0.0.1:1", getReq, time.Second)
	require.NoError(t, err)
	require.Equal(t, []byte("v-a"), resp.Resp.(*kvrpcpb.GetResponse).Value)
	require.EqualValues(t, 0, store.fastGetCalls.Load())
	require.EqualValues(t, 1, store.calls.Load())

	// Second CmdGet on the same ctx (e.g., retry after lock resolution) uses CallGetSync.
	resp, err = cli.SendRequest(ctx, "127.0.0.1:1", getReq, time.Second)
	require.NoError(t, err)
	require.Equal(t, []byte("get:a"), resp.Resp.(*kvrpcpb.GetResponse).Value)
	require.EqualValues(t, 1, store.fastGetCalls.Load())
	require.EqualValues(t, 1, store.calls.Load())
}

func TestSendRequestLocalFastAPIV2KeyspaceAndPagedCop(t *testing.T) {
	codec, err := apicodec.NewCodecV2(apicodec.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42},
		Name:     "ks42",
	})
	require.NoError(t, err)

	store := &fastAsyncLocalStore{fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9}}
	cli := NewRPCClient(WithLocalStore(store), WithCodec(codec))
	defer cli.Close()

	// 1. API V2 Get: codec prefixes key + populates APIVersion_V2, KeyspaceId=42, KeyspaceName="ks42".
	getReq := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("user-k")})
	getReq.Context.Peer = &metapb.Peer{StoreId: 9}
	encodedUserK := codec.EncodeKey([]byte("user-k"))
	resp, err := cli.SendRequest(context.Background(), "127.0.0.1:1", getReq, time.Second)
	require.NoError(t, err)
	require.Equal(t, append([]byte("get:"), encodedUserK...), resp.Resp.(*kvrpcpb.GetResponse).Value)
	require.Equal(t, int32(kvrpcpb.APIVersion_V2), store.lastAPIVersion.Load())
	require.True(t, store.lastHasKeyspaceID.Load())
	require.EqualValues(t, 42, store.lastKeyspaceID.Load())
	require.Equal(t, "ks42", store.lastKeyspaceName.Load())

	// 2. API V2 BatchGet: codec strips keyspace prefix from returned KvPair.Key.
	bgReq := tikvrpc.NewRequest(tikvrpc.CmdBatchGet, &kvrpcpb.BatchGetRequest{
		Keys: [][]byte{[]byte("k1"), []byte("k2")},
	})
	bgReq.Context.Peer = &metapb.Peer{StoreId: 9}
	resp, err = cli.SendRequest(context.Background(), "127.0.0.1:1", bgReq, time.Second)
	require.NoError(t, err)
	pairs := resp.Resp.(*kvrpcpb.BatchGetResponse).Pairs
	require.Len(t, pairs, 2)
	require.Equal(t, []byte("k1"), pairs[0].Key)
	require.Equal(t, []byte("k2"), pairs[1].Key)

	// 3. API V2 Paged Coprocessor: codec strips keyspace prefix from returned Response.Range.
	encStart, encEnd := codec.EncodeRange([]byte("a"), []byte("m"))
	store.copRespOverride.Store(&coprocessor.Response{
		Data:  []byte("page-1"),
		Range: &coprocessor.KeyRange{Start: encStart, End: encEnd},
	})
	copReq := tikvrpc.NewRequest(tikvrpc.CmdCop, &coprocessor.Request{
		Tp:         103,
		PagingSize: 128,
		Ranges:     []*coprocessor.KeyRange{{Start: []byte("a"), End: []byte("z")}},
	})
	copReq.Context.Peer = &metapb.Peer{StoreId: 9}
	resp, err = cli.SendRequest(context.Background(), "127.0.0.1:1", copReq, time.Second)
	require.NoError(t, err)
	copResp := resp.Resp.(*coprocessor.Response)
	require.Equal(t, []byte("page-1"), []byte(copResp.Data))
	require.NotNil(t, copResp.Range)
	require.Equal(t, []byte("a"), copResp.Range.Start)
	require.Equal(t, []byte("m"), copResp.Range.End)
	require.EqualValues(t, 1, store.fastCopCalls.Load())
}

type blockingAsyncLocalStore struct {
	fakeLocalStore
	started chan struct{}
	release chan struct{}
}

func (s *blockingAsyncLocalStore) Call(ctx context.Context, req []byte, resp *tikvpb.BatchCommandsResponse_Response, timeout time.Duration) error {
	select {
	case s.started <- struct{}{}:
	default:
	}
	<-s.release
	return s.fakeLocalStore.Call(ctx, req, resp, timeout)
}

// Regression test for F1: mutating or reusing *req after a cancellation
// callback fires must not race with the background sendRequestAsyncLocal
// goroutine reading req.Type or req.Context.
func TestSendRequestAsyncLocalCancelNoDataRace(t *testing.T) {
	for _, mode := range []string{"immediate", "after-start", "concurrent-return"} {
		store := &blockingAsyncLocalStore{
			fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 9},
			started:        make(chan struct{}, 1),
			release:        make(chan struct{}),
		}
		cli := NewRPCClient(WithLocalStore(store))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{})
		req.Context.Peer = &metapb.Peer{StoreId: 9}

		done := make(chan error, 1)
		cli.SendRequestAsync(ctx, "127.0.0.1:1", req, async.NewCallback(nil, func(_ *tikvrpc.Response, err error) {
			*req = tikvrpc.Request{}
			done <- err
		}))

		switch mode {
		case "immediate":
			cancel()
			require.ErrorIs(t, <-done, context.Canceled)
			close(store.release)
		case "after-start":
			<-store.started
			cancel()
			require.ErrorIs(t, <-done, context.Canceled)
			close(store.release)
		case "concurrent-return":
			<-store.started
			go cancel()
			close(store.release)
			<-done
		}
		time.Sleep(time.Millisecond)
		_ = cli.Close()
	}
}

// Regression test for nil executor: SendRequestAsync with async.NewCallback(nil, ...)
// must invoke the callback directly without panicking on cb.Schedule.
func TestSendRequestAsyncLocalNilExecutor(t *testing.T) {
	store := &fakeLocalStore{addr: "127.0.0.1:1", storeID: 9}
	cli := NewRPCClient(WithLocalStore(store))
	defer cli.Close()

	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("a")})
	req.Context.Peer = &metapb.Peer{StoreId: 9}

	got := make(chan struct {
		resp *tikvrpc.Response
		err  error
	}, 1)
	cli.SendRequestAsync(context.Background(), "127.0.0.1:1", req, async.NewCallback(nil, func(resp *tikvrpc.Response, err error) {
		got <- struct {
			resp *tikvrpc.Response
			err  error
		}{resp: resp, err: err}
	}))

	select {
	case res := <-got:
		require.NoError(t, res.err)
		require.Equal(t, []byte("v-a"), res.resp.Resp.(*kvrpcpb.GetResponse).Value)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for nil-executor callback")
	}
}
