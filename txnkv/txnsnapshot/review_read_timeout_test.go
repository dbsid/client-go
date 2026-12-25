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

package txnsnapshot_test

import (
	"bytes"
	"context"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/internal/logutil"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/txnsnapshot"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type slowDirectMissReadTimeoutStore struct {
	localAddr string

	directCalls atomic.Int32
	fastCalls   atomic.Int32
	pbCalls     atomic.Int32

	directMiss  atomic.Bool
	fastMiss    atomic.Bool
	directSleep atomic.Int64

	mu                  sync.Mutex
	observedTimeout     time.Duration
	observedHasDeadline bool
	observedRemaining   time.Duration
	observedMaxExecMs   uint64
}

func (s *slowDirectMissReadTimeoutStore) IsLocal(addr string, _ uint64) bool {
	return addr == s.localAddr
}

func (s *slowDirectMissReadTimeoutStore) CallGetDirectSync(_ context.Context, req *client.LocalDirectGetReq, resp *client.LocalDirectGetResp) (bool, error) {
	s.directCalls.Add(1)
	if d := time.Duration(s.directSleep.Load()); d > 0 {
		time.Sleep(d)
	}
	if s.directMiss.Load() {
		return false, nil
	}
	resp.Value = append([]byte("direct:"), req.Key...)
	return true, nil
}

func (s *slowDirectMissReadTimeoutStore) CallGetSync(_ context.Context, _ *kvrpcpb.Context, req *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, bool, error) {
	s.fastCalls.Add(1)
	if s.fastMiss.Load() {
		return nil, false, nil
	}
	return &kvrpcpb.GetResponse{Value: append([]byte("fast:"), req.Key...)}, true, nil
}

func (s *slowDirectMissReadTimeoutStore) CallBatchGetSync(context.Context, *kvrpcpb.Context, *kvrpcpb.BatchGetRequest) (*kvrpcpb.BatchGetResponse, bool, error) {
	return nil, false, nil
}

func (s *slowDirectMissReadTimeoutStore) CallPessimisticLockSync(context.Context, *kvrpcpb.Context, *kvrpcpb.PessimisticLockRequest) (*kvrpcpb.PessimisticLockResponse, bool, error) {
	return nil, false, nil
}

func (s *slowDirectMissReadTimeoutStore) Call(ctx context.Context, rawReq []byte, resp *tikvpb.BatchCommandsResponse_Response, timeout time.Duration) error {
	s.pbCalls.Add(1)
	decoded := &tikvpb.BatchCommandsRequest_Request{}
	if err := decoded.Unmarshal(rawReq); err != nil {
		return err
	}
	getReq := decoded.GetGet()
	dl, hasDL := ctx.Deadline()
	var rem time.Duration
	if hasDL {
		rem = time.Until(dl)
	}
	s.mu.Lock()
	s.observedTimeout = timeout
	s.observedHasDeadline = hasDL
	s.observedRemaining = rem
	if getReq != nil {
		s.observedMaxExecMs = getReq.GetContext().GetMaxExecutionDurationMs()
	}
	s.mu.Unlock()
	if getReq != nil {
		resp.Cmd = &tikvpb.BatchCommandsResponse_Response_Get{
			Get: &kvrpcpb.GetResponse{
				Value: append([]byte("pb:"), getReq.GetKey()...),
			},
		}
	}
	return nil
}

func TestReviewGetDirectMissSharesReadTimeoutBudget(t *testing.T) {
	util.EnableFailpoints()

	mockCli, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mockCli.Close() })

	localAddr := "store-local-1"
	storeID := cluster.AllocID()
	peerID := cluster.AllocID()
	cluster.AddStore(storeID, localAddr)
	cluster.Bootstrap(cluster.AllocID(), []uint64{storeID}, []uint64{peerID}, peerID)

	ls := &slowDirectMissReadTimeoutStore{localAddr: localAddr}
	rpcCli := client.NewRPCClient(client.WithLocalStore(ls))
	t.Cleanup(func() { _ = rpcCli.Close() })

	store, err := tikv.NewTestTiKVStore(rpcCli, pdClient, nil, nil, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpcCli)))

	// Warm the region cache so TryGetCachedLocalLeader hits on subsequent Gets.
	warmSnap := store.GetSnapshot(math.MaxUint64)
	warmEntry, err := warmSnap.Get(context.Background(), []byte("k-warm"))
	require.NoError(t, err)
	require.Equal(t, []byte("fast:k-warm"), warmEntry.Value)

	// 1. Partial readTimeout consumed by slow tryLocalGetDirectLocked miss:
	// fallback s.get with no ctx deadline must receive ONLY the remaining
	// start + s.readTimeout budget rather than a fresh full s.readTimeout.
	ls.directMiss.Store(true)
	ls.directSleep.Store(int64(75 * time.Millisecond))
	ls.pbCalls.Store(0)

	const readBudget = 200 * time.Millisecond
	snap1 := store.GetSnapshot(math.MaxUint64)
	snap1.SetKVReadTimeout(readBudget)
	entry1, err := snap1.Get(context.Background(), []byte("k-partial"))
	require.NoError(t, err)
	require.Equal(t, []byte("pb:k-partial"), entry1.Value)
	require.Equal(t, int32(1), ls.pbCalls.Load())

	ls.mu.Lock()
	obsTimeout := ls.observedTimeout
	obsHasDL := ls.observedHasDeadline
	obsRem := ls.observedRemaining
	obsMaxExecMs := ls.observedMaxExecMs
	ls.mu.Unlock()

	require.True(t, obsHasDL, "fallback attempt must carry shared attempt deadline")
	require.Greater(t, obsTimeout, time.Duration(0))
	require.LessOrEqual(t, obsTimeout, 140*time.Millisecond, "fallback timeout must deduct slow direct-get miss time from s.readTimeout")
	require.LessOrEqual(t, obsRem, 140*time.Millisecond, "attemptCtx deadline must reflect start + s.readTimeout")
	require.Greater(t, obsMaxExecMs, uint64(0))
	require.LessOrEqual(t, obsMaxExecMs, uint64(140), "wire MaxExecutionDurationMs must reflect remaining budget")

	// 2. Full readTimeout exhausted during slow tryLocalGetDirectLocked miss:
	// Attempt 1 must fail immediately with DeadlineExceeded without invoking
	// LocalStore.Call on Attempt 1 (verified under noRetryOnRpcError), while
	// normal retries still recover cleanly on round 2 with ReadTimeoutShort.
	ls.directSleep.Store(int64(60 * time.Millisecond))
	ls.pbCalls.Store(0)
	require.NoError(t, failpoint.Enable("tikvclient/noRetryOnRpcError", "return(true)"))
	snap2 := store.GetSnapshot(math.MaxUint64)
	snap2.SetKVReadTimeout(30 * time.Millisecond)
	_, err = snap2.Get(context.Background(), []byte("k-expired"))
	require.NoError(t, failpoint.Disable("tikvclient/noRetryOnRpcError"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Zero(t, ls.pbCalls.Load(), "expired first attempt must not invoke LocalStore.Call")

	// Without noRetryOnRpcError, expired round 1 triggers configurable-timeout
	// recovery to round 2 (ReadTimeoutShort) and succeeds without hanging.
	snap3 := store.GetSnapshot(math.MaxUint64)
	snap3.SetKVReadTimeout(30 * time.Millisecond)
	entry3, err := snap3.Get(context.Background(), []byte("k-recover"))
	require.NoError(t, err)
	require.Equal(t, []byte("pb:k-recover"), entry3.Value)
	require.Equal(t, int32(1), ls.pbCalls.Load())
	ls.mu.Lock()
	round2Timeout := ls.observedTimeout
	ls.mu.Unlock()
	require.Greater(t, round2Timeout, time.Second, "round 2 retry must restore ReadTimeoutShort after round 1 readTimeout expires")
}

type slowLocatePDClient struct {
	pd.Client
	getRegionDelay *atomic.Int64
	getRegionCalls *atomic.Int32
}

func (c *slowLocatePDClient) WithCallerComponent(component caller.Component) pd.Client {
	return &slowLocatePDClient{
		Client:         c.Client.WithCallerComponent(component),
		getRegionDelay: c.getRegionDelay,
		getRegionCalls: c.getRegionCalls,
	}
}

func (c *slowLocatePDClient) GetRegion(ctx context.Context, key []byte, opts ...opt.GetRegionOption) (*router.Region, error) {
	c.getRegionCalls.Add(1)
	if d := time.Duration(c.getRegionDelay.Load()); d > 0 {
		time.Sleep(d)
	}
	return c.Client.GetRegion(ctx, key, opts...)
}

func TestReviewGetColdCacheDoesNotArmOnceAttemptDeadlineBeforeLocateKey(t *testing.T) {
	util.EnableFailpoints()

	mockCli, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mockCli.Close() })

	localAddr := "store-local-cold"
	storeID := cluster.AllocID()
	peerID := cluster.AllocID()
	cluster.AddStore(storeID, localAddr)
	cluster.Bootstrap(cluster.AllocID(), []uint64{storeID}, []uint64{peerID}, peerID)

	slowPD := &slowLocatePDClient{
		Client:         pdClient,
		getRegionDelay: &atomic.Int64{},
		getRegionCalls: &atomic.Int32{},
	}
	slowPD.getRegionDelay.Store(int64(80 * time.Millisecond))

	ls := &slowDirectMissReadTimeoutStore{localAddr: localAddr}
	ls.fastMiss.Store(true)
	rpcCli := client.NewRPCClient(client.WithLocalStore(ls))
	t.Cleanup(func() { _ = rpcCli.Close() })

	store, err := tikv.NewTestTiKVStore(rpcCli, slowPD, nil, nil, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpcCli)))

	// Cold region cache: tryLocalGetDirectLocked skips pre-execution (!cachedOK),
	// so slow LocateKey (80ms) must NOT consume s.readTimeout (40ms) or expire
	// the first TiKV Get RPC before it is even sent.
	require.NoError(t, failpoint.Enable("tikvclient/noRetryOnRpcError", "return(true)"))
	snap := store.GetSnapshot(math.MaxUint64)
	snap.SetKVReadTimeout(40 * time.Millisecond)
	entry, err := snap.Get(context.Background(), []byte("k-cold-cache"))
	require.NoError(t, failpoint.Disable("tikvclient/noRetryOnRpcError"))

	require.NoError(t, err)
	require.Equal(t, []byte("pb:k-cold-cache"), entry.Value)
	require.GreaterOrEqual(t, slowPD.getRegionCalls.Load(), int32(1))
	require.Zero(t, ls.directCalls.Load(), "cold cache must skip direct local execution")
	require.Equal(t, int32(1), ls.pbCalls.Load(), "first TiKV Get must execute with full s.readTimeout after slow LocateKey")

	ls.mu.Lock()
	obsTimeout := ls.observedTimeout
	obsMaxExecMs := ls.observedMaxExecMs
	ls.mu.Unlock()
	require.GreaterOrEqual(t, obsTimeout, 30*time.Millisecond)
	require.GreaterOrEqual(t, obsMaxExecMs, uint64(30))
}

func TestReviewGetDirectMissWithDeadlineBearingCtxSharesReadTimeoutBudget(t *testing.T) {
	util.EnableFailpoints()

	mockCli, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mockCli.Close() })

	localAddr := "store-local-sql-ctx"
	storeID := cluster.AllocID()
	peerID := cluster.AllocID()
	cluster.AddStore(storeID, localAddr)
	cluster.Bootstrap(cluster.AllocID(), []uint64{storeID}, []uint64{peerID}, peerID)

	ls := &slowDirectMissReadTimeoutStore{localAddr: localAddr}
	rpcCli := client.NewRPCClient(client.WithLocalStore(ls))
	t.Cleanup(func() { _ = rpcCli.Close() })

	store, err := tikv.NewTestTiKVStore(rpcCli, pdClient, nil, nil, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpcCli)))

	// Warm the region cache so direct local execution runs.
	warmSnap := store.GetSnapshot(math.MaxUint64)
	warmEntry, err := warmSnap.Get(context.Background(), []byte("k-warm-sql"))
	require.NoError(t, err)
	require.Equal(t, []byte("fast:k-warm-sql"), warmEntry.Value)

	// 1. Deadline-bearing SQL ctx (5s) with tighter s.readTimeout (200ms):
	// slow direct-path miss (75ms) must share directStart + 200ms with the
	// fallback RPC instead of granting a fresh 200ms.
	ls.directMiss.Store(true)
	ls.directSleep.Store(int64(75 * time.Millisecond))
	ls.pbCalls.Store(0)

	sqlCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	snap1 := store.GetSnapshot(math.MaxUint64)
	snap1.SetKVReadTimeout(200 * time.Millisecond)
	entry1, err := snap1.Get(sqlCtx, []byte("k-sql-partial"))
	require.NoError(t, err)
	require.Equal(t, []byte("pb:k-sql-partial"), entry1.Value)
	require.Equal(t, int32(1), ls.pbCalls.Load())

	ls.mu.Lock()
	obsTimeout := ls.observedTimeout
	obsHasDL := ls.observedHasDeadline
	obsRem := ls.observedRemaining
	obsMaxExecMs := ls.observedMaxExecMs
	ls.mu.Unlock()

	require.True(t, obsHasDL)
	require.Greater(t, obsTimeout, time.Duration(0))
	require.LessOrEqual(t, obsTimeout, 140*time.Millisecond, "deadline-bearing ctx must still deduct slow direct-get miss time from s.readTimeout")
	require.LessOrEqual(t, obsRem, 140*time.Millisecond, "attemptCtx deadline must reflect directStart + s.readTimeout")
	require.Greater(t, obsMaxExecMs, uint64(0))
	require.LessOrEqual(t, obsMaxExecMs, uint64(140))

	// 2. Full s.readTimeout exhaustion under a 5s deadline-bearing SQL ctx:
	// Attempt 1 must fail immediately with DeadlineExceeded without calling LocalStore.Call,
	// and normal retries recover on round 2.
	ls.directSleep.Store(int64(60 * time.Millisecond))
	ls.pbCalls.Store(0)
	require.NoError(t, failpoint.Enable("tikvclient/noRetryOnRpcError", "return(true)"))
	snap2 := store.GetSnapshot(math.MaxUint64)
	snap2.SetKVReadTimeout(30 * time.Millisecond)
	_, err = snap2.Get(sqlCtx, []byte("k-sql-expired"))
	require.NoError(t, failpoint.Disable("tikvclient/noRetryOnRpcError"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Zero(t, ls.pbCalls.Load(), "expired directStart + s.readTimeout under 5s ctx must not invoke LocalStore.Call")

	snap3 := store.GetSnapshot(math.MaxUint64)
	snap3.SetKVReadTimeout(30 * time.Millisecond)
	entry3, err := snap3.Get(sqlCtx, []byte("k-sql-recover"))
	require.NoError(t, err)
	require.Equal(t, []byte("pb:k-sql-recover"), entry3.Value)
	require.Equal(t, int32(1), ls.pbCalls.Load())
	ls.mu.Lock()
	round2Timeout := ls.observedTimeout
	ls.mu.Unlock()
	require.Greater(t, round2Timeout, time.Second)
}

type observedGetRPC struct {
	addr           string
	peerStoreID    uint64
	reqReplicaRead bool
	ctxReplicaRead bool
	maxExecMs      uint64
	timeout        time.Duration
}

type replicaReadInspectClient struct {
	inner             *client.RPCClient
	localAddr         string
	failShortTimeouts atomic.Bool

	mu    sync.Mutex
	calls []observedGetRPC
}

func (c *replicaReadInspectClient) Close() error                                { return nil }
func (c *replicaReadInspectClient) CloseAddr(string) error                      { return nil }
func (c *replicaReadInspectClient) SetEventListener(client.ClientEventListener) {}
func (c *replicaReadInspectClient) DirectLocalStore() client.LocalStore {
	return c.inner.DirectLocalStore()
}

func (c *replicaReadInspectClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if req.Type == tikvrpc.CmdGet {
		c.mu.Lock()
		c.calls = append(c.calls, observedGetRPC{
			addr:           addr,
			peerStoreID:    req.Context.GetPeer().GetStoreId(),
			reqReplicaRead: req.ReplicaRead,
			ctxReplicaRead: req.Context.GetReplicaRead(),
			maxExecMs:      req.Context.GetMaxExecutionDurationMs(),
			timeout:        timeout,
		})
		c.mu.Unlock()
		if c.failShortTimeouts.Load() && timeout < time.Second {
			return nil, errors.WithStack(context.DeadlineExceeded)
		}
	}
	if addr == c.localAddr {
		return c.inner.SendRequest(ctx, addr, req, timeout)
	}
	return nil, errors.WithStack(context.DeadlineExceeded)
}

func (c *replicaReadInspectClient) SendRequestAsync(ctx context.Context, addr string, req *tikvrpc.Request, cb async.Callback[*tikvrpc.Response]) {
	c.inner.SendRequestAsync(ctx, addr, req, cb)
}

func (c *replicaReadInspectClient) resetCalls() {
	c.mu.Lock()
	c.calls = nil
	c.mu.Unlock()
}

func (c *replicaReadInspectClient) snapshotCalls() []observedGetRPC {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]observedGetRPC, len(c.calls))
	copy(out, c.calls)
	return out
}

func TestReviewGetThreeReplicaDirectMissExpiredAndFollowerTimeoutResetReplicaRead(t *testing.T) {
	util.EnableFailpoints()

	mockCli, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mockCli.Close() })

	localAddr := "store-local-3rep-1"
	followerAddr2 := "store-remote-3rep-2"
	followerAddr3 := "store-remote-3rep-3"
	storeID1 := cluster.AllocID()
	storeID2 := cluster.AllocID()
	storeID3 := cluster.AllocID()
	peerID1 := cluster.AllocID()
	peerID2 := cluster.AllocID()
	peerID3 := cluster.AllocID()
	cluster.AddStore(storeID1, localAddr)
	cluster.AddStore(storeID2, followerAddr2)
	cluster.AddStore(storeID3, followerAddr3)
	cluster.Bootstrap(cluster.AllocID(), []uint64{storeID1, storeID2, storeID3}, []uint64{peerID1, peerID2, peerID3}, peerID1)

	ls := &slowDirectMissReadTimeoutStore{localAddr: localAddr}
	ls.fastMiss.Store(true)
	rpcCli := client.NewRPCClient(client.WithLocalStore(ls))
	t.Cleanup(func() { _ = rpcCli.Close() })

	inspectCli := &replicaReadInspectClient{
		inner:     rpcCli,
		localAddr: localAddr,
	}
	store, err := tikv.NewTestTiKVStore(inspectCli, pdClient, nil, nil, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(inspectCli)))

	// Warm the 3-replica region cache so TryGetCachedLocalLeader hits on subsequent Gets.
	warmSnap := store.GetSnapshot(math.MaxUint64)
	warmEntry, err := warmSnap.Get(context.Background(), []byte("k-warm-3rep"))
	require.NoError(t, err)
	require.Equal(t, []byte("pb:k-warm-3rep"), warmEntry.Value)

	t.Run("ExpiredFirstReadDeadlineAdvancesDirectlyToLeaderRound2", func(t *testing.T) {
		ls.directCalls.Store(0)
		ls.pbCalls.Store(0)
		ls.directMiss.Store(true)
		ls.directSleep.Store(int64(60 * time.Millisecond))
		inspectCli.failShortTimeouts.Store(false)
		inspectCli.resetCalls()

		snap := store.GetSnapshot(math.MaxUint64)
		snap.SetKVReadTimeout(25 * time.Millisecond)
		entry, err := snap.Get(context.Background(), []byte("k-3rep-expired"))
		require.NoError(t, err)
		require.Equal(t, []byte("pb:k-3rep-expired"), entry.Value)
		require.Equal(t, int32(1), ls.directCalls.Load())
		require.Equal(t, int32(1), ls.pbCalls.Load())

		calls := inspectCli.snapshotCalls()
		require.Len(t, calls, 1, "expired firstReadDeadline must advance directly to round 2 without failing across followers")
		require.Equal(t, localAddr, calls[0].addr)
		require.Equal(t, storeID1, calls[0].peerStoreID)
		require.False(t, calls[0].reqReplicaRead, "round-2 leader retry must keep ReplicaRead == false")
		require.False(t, calls[0].ctxReplicaRead, "round-2 leader wire Context.ReplicaRead must be false")
		require.Equal(t, client.ReadTimeoutShort, calls[0].timeout)
		require.Equal(t, uint64(client.ReadTimeoutShort.Milliseconds()), calls[0].maxExecMs)

		ls.mu.Lock()
		wireMaxExecMs := ls.observedMaxExecMs
		ls.mu.Unlock()
		require.Greater(t, wireMaxExecMs, uint64((client.ReadTimeoutShort-time.Second).Milliseconds()))
		require.LessOrEqual(t, wireMaxExecMs, uint64(client.ReadTimeoutShort.Milliseconds()))
	})

	t.Run("Round1FollowerFailoverResetsReplicaReadOnRound2LeaderRetry", func(t *testing.T) {
		ls.directCalls.Store(0)
		ls.pbCalls.Store(0)
		ls.directMiss.Store(true)
		ls.directSleep.Store(0)
		inspectCli.failShortTimeouts.Store(true)
		inspectCli.resetCalls()

		snap := store.GetSnapshot(math.MaxUint64)
		snap.SetKVReadTimeout(40 * time.Millisecond)
		entry, err := snap.Get(context.Background(), []byte("k-3rep-follower-reset"))
		require.NoError(t, err)
		require.Equal(t, []byte("pb:k-3rep-follower-reset"), entry.Value)

		calls := inspectCli.snapshotCalls()
		require.Len(t, calls, 4, "round 1 tries leader + 2 followers, then round 2 retries leader with ReadTimeoutShort")
		require.Equal(t, storeID1, calls[0].peerStoreID)
		require.False(t, calls[0].reqReplicaRead)
		require.NotEqual(t, storeID1, calls[1].peerStoreID)
		require.True(t, calls[1].reqReplicaRead, "round-1 follower attempt mutates req.ReplicaRead = true")
		require.NotEqual(t, storeID1, calls[2].peerStoreID)
		require.True(t, calls[2].reqReplicaRead)

		// Round-2 leader retry MUST reset req.ReplicaRead back to false.
		require.Equal(t, localAddr, calls[3].addr)
		require.Equal(t, storeID1, calls[3].peerStoreID)
		require.False(t, calls[3].reqReplicaRead, "round-2 leader retry must reset req.ReplicaRead == false")
		require.False(t, calls[3].ctxReplicaRead, "round-2 leader wire Context.ReplicaRead must be false")
		require.Equal(t, client.ReadTimeoutShort, calls[3].timeout)
		require.Equal(t, uint64(client.ReadTimeoutShort.Milliseconds()), calls[3].maxExecMs)
	})
}

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) Sync() error { return nil }

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestReviewGetNoisyTenantExpiredFirstReadDeadlineNoBusySpinOrNegativeSlowLog(t *testing.T) {
	util.EnableFailpoints()

	mockCli, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mockCli.Close() })

	localAddr := "store-local-noisy-1"
	storeID := cluster.AllocID()
	peerID := cluster.AllocID()
	cluster.AddStore(storeID, localAddr)
	cluster.Bootstrap(cluster.AllocID(), []uint64{storeID}, []uint64{peerID}, peerID)

	ls := &slowDirectMissReadTimeoutStore{localAddr: localAddr}
	ls.fastMiss.Store(true)
	rpcCli := client.NewRPCClient(client.WithLocalStore(ls))
	t.Cleanup(func() { _ = rpcCli.Close() })

	store, err := tikv.NewTestTiKVStore(rpcCli, pdClient, nil, nil, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpcCli)))

	// Warm the region cache and mark the leader store as blaming resource group "rg-noisy".
	warmSnap := store.GetSnapshot(math.MaxUint64)
	warmEntry, err := warmSnap.Get(context.Background(), []byte("k-warm-noisy"))
	require.NoError(t, err)
	require.Equal(t, []byte("pb:k-warm-noisy"), warmEntry.Value)

	store.GetRegionCache().GetClientEventListener().OnHealthFeedback(&kvrpcpb.HealthFeedback{
		StoreId:       storeID,
		FeedbackSeqNo: 1,
		NoisyGroups:   &kvrpcpb.NoisyGroups{Names: []string{"rg-noisy"}},
	})

	logBuf := &syncLogBuffer{}
	enc := zapcore.NewConsoleEncoder(zap.NewDevelopmentEncoderConfig())
	testLogger := zap.New(zapcore.NewCore(enc, logBuf, zapcore.DebugLevel))
	ctx := context.WithValue(context.Background(), logutil.CtxLogKey, testLogger)

	ls.directCalls.Store(0)
	ls.pbCalls.Store(0)
	ls.directMiss.Store(true)
	ls.directSleep.Store(int64(55 * time.Millisecond))

	stats := &txnsnapshot.SnapshotRuntimeStats{}
	snap := store.GetSnapshot(math.MaxUint64)
	snap.SetRuntimeStats(stats)
	snap.SetResourceGroupName("rg-noisy")
	snap.SetKVReadTimeout(25 * time.Millisecond)

	start := time.Now()
	entry, err := snap.Get(ctx, []byte("k-noisy-expired"))
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Equal(t, []byte("pb:k-noisy-expired"), entry.Value)
	require.Equal(t, int32(1), ls.directCalls.Load())
	require.Equal(t, int32(1), ls.pbCalls.Load())
	require.Less(t, elapsed, 400*time.Millisecond, "expired firstReadDeadline on noisy-tenant leader must not spin 10x BoTiKVServerBusy")
	require.NotContains(t, stats.String(), "tikvServerBusy", "must not incur BoTiKVServerBusy backoff before round-2 RPC")

	logs := logBuf.String()
	require.NotContains(t, logs, "timeout: -1ns", "must never emit negative-timeout slow log")
	require.NotContains(t, logs, "read timeout (noisy tenant)", "must not trigger noisy-tenant timeout spin without sending round-1 RPC")

	ls.mu.Lock()
	round2Timeout := ls.observedTimeout
	round2MaxExecMs := ls.observedMaxExecMs
	ls.mu.Unlock()
	require.Greater(t, round2Timeout, client.ReadTimeoutShort-time.Second)
	require.LessOrEqual(t, round2Timeout, client.ReadTimeoutShort)
	require.Greater(t, round2MaxExecMs, uint64((client.ReadTimeoutShort-time.Second).Milliseconds()))
	require.LessOrEqual(t, round2MaxExecMs, uint64(client.ReadTimeoutShort.Milliseconds()))
}
