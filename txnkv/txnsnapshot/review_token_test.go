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
	"context"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/txnsnapshot"
	"github.com/tikv/client-go/v2/util/async"
)

type reviewTokenLocal struct {
	client.LocalStore
	client.LocalFastSyncStore
	storeID uint64
	calls   atomic.Int32
	cancel  context.CancelFunc
}

func (s *reviewTokenLocal) IsLocal(_ string, id uint64) bool { return id == s.storeID }

func (s *reviewTokenLocal) CallBatchGetSync(_ context.Context, _ *kvrpcpb.Context, _ *kvrpcpb.BatchGetRequest) (*kvrpcpb.BatchGetResponse, bool, error) {
	// Cancel the parent as the last local response arrives. Both regions have
	// acquired a token, and the outer BatchGet has not driven its runloop yet.
	if s.calls.Add(1) == 2 && s.cancel != nil {
		s.cancel()
	}
	return &kvrpcpb.BatchGetResponse{}, true, nil
}

func TestReviewStoreTokenAfterBatchCancel(t *testing.T) {
	restore := config.UpdateGlobal(func(c *config.Config) { c.EnableAsyncBatchGet = true })
	defer restore()
	defer kv.StoreLimit.Store(kv.StoreLimit.Load())
	kv.StoreLimit.Store(2)
	for _, tc := range []string{"control", "cancel"} {
		t.Run(tc, func(t *testing.T) {
			mock, cluster, pd, err := testutils.NewMockTiKV("", nil)
			require.NoError(t, err)
			defer mock.Close()
			id, _, _ := testutils.BootstrapWithMultiRegions(cluster, []byte("m"))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			local := &reviewTokenLocal{storeID: id}
			if tc == "cancel" {
				local.cancel = cancel
			}
			rpc := client.NewRPCClient(client.WithLocalStore(local))
			store, err := tikv.NewTestTiKVStore(rpc, pd, nil, nil, 0)
			require.NoError(t, err)
			defer store.Close()
			keys := [][]byte{[]byte("a"), []byte("z")}
			_, err = store.GetSnapshot(math.MaxUint64).BatchGet(ctx, keys)
			require.Equal(t, int32(2), local.calls.Load())
			if tc == "cancel" {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.NoError(t, err)
			}
			t.Logf("two-region BatchGet: calls=%d err=%v", local.calls.Load(), err)
			fresh, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			_, err = store.GetSnapshot(math.MaxUint64).BatchGet(fresh, keys[:1])
			t.Logf("fresh single-region BatchGet: calls=%d err=%v", local.calls.Load(), err)
			require.NoError(t, err, "store capacity must recover after both local requests have completed")
			require.Equal(t, int32(3), local.calls.Load())
		})
	}
}

type blockingBatchGetLocal struct {
	client.LocalStore
	client.LocalFastSyncStore
	storeID    uint64
	calls      atomic.Int32
	enteredCh  chan struct{}
	releaseCh  chan struct{}
	useGate    atomic.Bool
	regionBusy atomic.Bool
}

func (s *blockingBatchGetLocal) IsLocal(_ string, id uint64) bool { return id == s.storeID }

func (s *blockingBatchGetLocal) Call(_ context.Context, _ []byte, _ *tikvpb.BatchCommandsResponse_Response, _ time.Duration) error {
	return client.ErrLocalStoreUnavailable
}

func (s *blockingBatchGetLocal) CallBatchGetSync(_ context.Context, _ *kvrpcpb.Context, req *kvrpcpb.BatchGetRequest) (*kvrpcpb.BatchGetResponse, bool, error) {
	s.calls.Add(1)
	if s.useGate.Load() {
		select {
		case s.enteredCh <- struct{}{}:
		default:
		}
		<-s.releaseCh
	}
	if s.regionBusy.CompareAndSwap(true, false) {
		return &kvrpcpb.BatchGetResponse{
			RegionError: &errorpb.Error{ServerIsBusy: &errorpb.ServerIsBusy{BackoffMs: 1}},
		}, true, nil
	}
	pairs := make([]*kvrpcpb.KvPair, 0, len(req.Keys))
	for _, k := range req.Keys {
		pairs = append(pairs, &kvrpcpb.KvPair{Key: k, Value: append([]byte("val-"), k...)})
	}
	return &kvrpcpb.BatchGetResponse{Pairs: pairs}, true, nil
}

type cancelAwareRemoteClient struct {
	tikv.Client
	localClient tikv.Client
	localStore  uint64
	remoteCalls atomic.Int32
	enteredCh   chan struct{}
	releaseCh   chan struct{}
	blockRemote atomic.Bool
	workers     sync.WaitGroup
}

func (c *cancelAwareRemoteClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if c.localStore != 0 && req.Context.GetPeer().GetStoreId() == c.localStore {
		return c.localClient.SendRequest(ctx, addr, req, timeout)
	}
	if req.Type == tikvrpc.CmdBatchGet {
		c.remoteCalls.Add(1)
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

func (c *cancelAwareRemoteClient) SendRequestAsync(ctx context.Context, addr string, req *tikvrpc.Request, cb async.Callback[*tikvrpc.Response]) {
	if c.localStore != 0 && req.Context.GetPeer().GetStoreId() == c.localStore {
		c.localClient.SendRequestAsync(ctx, addr, req, cb)
		return
	}
	if req.Type == tikvrpc.CmdBatchGet {
		c.remoteCalls.Add(1)
	}
	var done sync.Once
	finish := func(resp *tikvrpc.Response, err error) {
		done.Do(func() {
			cb.Schedule(resp, err)
		})
	}
	stop := context.AfterFunc(ctx, func() {
		finish(nil, ctx.Err())
	})
	c.workers.Add(1)
	go func() {
		defer c.workers.Done()
		defer stop()
		if c.blockRemote.Load() && req.Type == tikvrpc.CmdBatchGet {
			select {
			case c.enteredCh <- struct{}{}:
			default:
			}
			<-c.releaseCh
		}
		resp, err := c.Client.SendRequest(context.Background(), addr, req, time.Second)
		finish(resp, err)
	}()
}

func TestReviewAsyncBatchGetCancelAndRecoveryScenarios(t *testing.T) {
	restore := config.UpdateGlobal(func(c *config.Config) { c.EnableAsyncBatchGet = true })
	defer restore()
	defer kv.StoreLimit.Store(kv.StoreLimit.Load())

	t.Run("PreSubmitCancel", func(t *testing.T) {
		kv.StoreLimit.Store(2)
		mock, cluster, pd, err := testutils.NewMockTiKV("", nil)
		require.NoError(t, err)
		defer mock.Close()
		id, _, _ := testutils.BootstrapWithMultiRegions(cluster, []byte("m"))
		local := &blockingBatchGetLocal{storeID: id}
		rpc := client.NewRPCClient(client.WithLocalStore(local))
		store, err := tikv.NewTestTiKVStore(rpc, pd, nil, nil, 0)
		require.NoError(t, err)
		defer store.Close()

		// Warm region cache first so BatchGet reaches asyncBatchGetByRegions directly.
		_, err = store.GetSnapshot(math.MaxUint64).BatchGet(context.Background(), [][]byte{[]byte("a"), []byte("z")})
		require.NoError(t, err)
		local.calls.Store(0)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err = store.GetSnapshot(math.MaxUint64).BatchGet(ctx, [][]byte{[]byte("a"), []byte("z")})
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, local.calls.Load())

		res, err := store.GetSnapshot(math.MaxUint64).BatchGet(context.Background(), [][]byte{[]byte("a")})
		require.NoError(t, err)
		require.Equal(t, []byte("val-a"), res["a"].Value)
	})

	t.Run("InFlightHoldRetainedWhileRunningAndReleasedAfterCompletion", func(t *testing.T) {
		kv.StoreLimit.Store(2)
		mock, cluster, pd, err := testutils.NewMockTiKV("", nil)
		require.NoError(t, err)
		defer mock.Close()
		id, _, _ := testutils.BootstrapWithMultiRegions(cluster, []byte("m"))
		local := &blockingBatchGetLocal{
			storeID:   id,
			enteredCh: make(chan struct{}, 2),
			releaseCh: make(chan struct{}),
		}
		rpc := client.NewRPCClient(client.WithLocalStore(local))
		store, err := tikv.NewTestTiKVStore(rpc, pd, nil, nil, 0)
		require.NoError(t, err)
		defer store.Close()

		local.useGate.Store(true)
		ctx, cancel := context.WithCancel(context.Background())
		stats := &txnsnapshot.SnapshotRuntimeStats{}
		snap := store.GetSnapshot(math.MaxUint64)
		snap.SetRuntimeStats(stats)

		errCh := make(chan error, 1)
		go func() {
			_, bErr := snap.BatchGet(ctx, [][]byte{[]byte("a"), []byte("z")})
			errCh <- bErr
		}()

		// Wait for both regions to enter CallBatchGetSync (both hold Store tokens).
		<-local.enteredCh
		<-local.enteredCh

		// Cancel caller while both underlying local reads are still running.
		cancel()
		require.ErrorIs(t, <-errCh, context.Canceled)
		// Touch stats immediately after return to ensure late completion cannot race on stats.
		_ = stats.Clone()

		// Underlying local calls are still blocked, so both Store tokens must remain held.
		_, busyErr := store.GetSnapshot(math.MaxUint64).BatchGet(context.Background(), [][]byte{[]byte("a")})
		require.Error(t, busyErr, "store tokens must stay held while underlying local reads are still running")

		// Unblock the underlying local reads; tokens must recover without any RunLoop polling.
		local.useGate.Store(false)
		close(local.releaseCh)
		require.Eventually(t, func() bool {
			res, rErr := store.GetSnapshot(math.MaxUint64).BatchGet(context.Background(), [][]byte{[]byte("a")})
			return rErr == nil && string(res["a"].Value) == "val-a"
		}, time.Second, 2*time.Millisecond)
		_ = stats.Clone()
	})

	t.Run("QueuedCancelAndRetryAfterCancel", func(t *testing.T) {
		kv.StoreLimit.Store(2)
		mock, cluster, pd, err := testutils.NewMockTiKV("", nil)
		require.NoError(t, err)
		defer mock.Close()
		id, _, _ := testutils.BootstrapWithMultiRegions(cluster, []byte("m"))
		local := &blockingBatchGetLocal{
			storeID:   id,
			enteredCh: make(chan struct{}, 2),
			releaseCh: make(chan struct{}),
		}
		rpc := client.NewRPCClient(client.WithLocalStore(local), client.WithLocalAsyncPool(1, 4))
		store, err := tikv.NewTestTiKVStore(rpc, pd, nil, nil, 0)
		require.NoError(t, err)
		defer store.Close()

		local.useGate.Store(true)
		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, bErr := store.GetSnapshot(math.MaxUint64).BatchGet(ctx, [][]byte{[]byte("a"), []byte("z")})
			errCh <- bErr
		}()

		// First region enters worker; second region is queued behind the single worker.
		<-local.enteredCh
		cancel()
		require.ErrorIs(t, <-errCh, context.Canceled)

		local.useGate.Store(false)
		close(local.releaseCh)

		// Next multi-region BatchGet with injected ServerIsBusy retry must succeed cleanly.
		local.regionBusy.Store(true)
		require.Eventually(t, func() bool {
			res, rErr := store.GetSnapshot(math.MaxUint64).BatchGet(context.Background(), [][]byte{[]byte("a"), []byte("z")})
			return rErr == nil && string(res["a"].Value) == "val-a" && string(res["z"].Value) == "val-z"
		}, 2*time.Second, 5*time.Millisecond)
	})

	t.Run("RemoteAndMixedLocalRemoteBatchCancel", func(t *testing.T) {
		kv.StoreLimit.Store(1)
		mock, cluster, pd, err := testutils.NewMockTiKV("", nil)
		require.NoError(t, err)
		defer mock.Close()

		s1, s2 := cluster.AllocID(), cluster.AllocID()
		cluster.AddStore(s1, "store1")
		cluster.AddStore(s2, "store2")
		p1, p2 := cluster.AllocID(), cluster.AllocID()
		cluster.Bootstrap(cluster.AllocID(), []uint64{s1, s2}, []uint64{p1, p2}, p1)
		r1, _, _, _ := cluster.GetRegionByKey([]byte("a"))
		r2ID := cluster.AllocID()
		r2p1, r2p2 := cluster.AllocID(), cluster.AllocID()
		cluster.Split(r1.GetId(), r2ID, []byte("m"), []uint64{r2p1, r2p2}, r2p2)

		local := &blockingBatchGetLocal{
			storeID:   s1,
			enteredCh: make(chan struct{}, 2),
			releaseCh: make(chan struct{}),
		}
		rpcLocal := client.NewRPCClient(client.WithLocalStore(local))
		defer rpcLocal.Close()

		mixed := &cancelAwareRemoteClient{
			Client:      mock,
			localClient: rpcLocal,
			localStore:  s1,
			enteredCh:   make(chan struct{}, 2),
			releaseCh:   make(chan struct{}),
		}
		var releaseOnce sync.Once
		releaseRemote := func() {
			releaseOnce.Do(func() {
				mixed.blockRemote.Store(false)
				close(mixed.releaseCh)
			})
		}
		mixed.blockRemote.Store(true)
		store, err := tikv.NewTestTiKVStore(mixed, pd, nil, nil, 0)
		require.NoError(t, err)
		defer store.Close()
		defer func() {
			releaseRemote()
			mixed.workers.Wait()
		}()

		ctx, cancel := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() {
			_, bErr := store.GetSnapshot(math.MaxUint64).BatchGet(ctx, [][]byte{[]byte("a"), []byte("z")})
			errCh <- bErr
		}()

		// Remote region ("z" on store2) blocks; local region ("a" on store1) completes asynchronously.
		<-mixed.enteredCh
		cancel()
		require.ErrorIs(t, <-errCh, context.Canceled)

		// While remote transport is still blocked on releaseCh, local store1 (StoreLimit=1)
		// recovers capacity as soon as its local worker finishes.
		require.Eventually(t, func() bool {
			localRes, lErr := store.GetSnapshot(math.MaxUint64).BatchGet(context.Background(), [][]byte{[]byte("a")})
			return lErr == nil && string(localRes["a"].Value) == "val-a"
		}, time.Second, 2*time.Millisecond)

		releaseRemote()
		mixed.workers.Wait()

		// Both store1 (local) and store2 (remote) have StoreLimit=1 and must recover capacity!
		var res map[string]kv.ValueEntry
		require.Eventually(t, func() bool {
			var rErr error
			res, rErr = store.GetSnapshot(math.MaxUint64).BatchGet(context.Background(), [][]byte{[]byte("a"), []byte("z")})
			return rErr == nil
		}, time.Second, 2*time.Millisecond)
		require.Equal(t, []byte("val-a"), res["a"].Value)
		require.GreaterOrEqual(t, mixed.remoteCalls.Load(), int32(2))
	})
}

// ownershipProbeLocal records the key bytes a local BatchGet worker reads
// when it resumes after the caller has already returned on cancellation.
type ownershipProbeLocal struct {
	*blockingBatchGetLocal
	seen chan string
}

func (s *ownershipProbeLocal) CallBatchGetSync(ctx context.Context, _ *kvrpcpb.Context, req *kvrpcpb.BatchGetRequest) (*kvrpcpb.BatchGetResponse, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, true, err
	}
	k := req.Keys[0]
	orig := string(k)
	s.enteredCh <- struct{}{}
	<-s.releaseCh
	s.seen <- orig + " -> " + string(k)
	return &kvrpcpb.BatchGetResponse{}, true, nil
}

// A local worker descheduled between its ctx check and packing the FFI
// arguments must still see the keys of its own request after the caller
// canceled, returned and reused its key buffers.
func TestAsyncBatchGetLocalWorkerOwnsKeysAfterCancel(t *testing.T) {
	defer config.UpdateGlobal(func(c *config.Config) { c.EnableAsyncBatchGet = true })()
	defer kv.StoreLimit.Store(kv.StoreLimit.Load())
	kv.StoreLimit.Store(2)
	mock, cluster, pd, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	defer mock.Close()
	id, _, _ := testutils.BootstrapWithMultiRegions(cluster, []byte("m"))
	ls := &ownershipProbeLocal{
		blockingBatchGetLocal: &blockingBatchGetLocal{storeID: id, enteredCh: make(chan struct{}, 2), releaseCh: make(chan struct{})},
		seen:                  make(chan string, 2),
	}
	rpc := client.NewRPCClient(client.WithLocalStore(ls), client.WithLocalAsyncPool(2, 4))
	store, err := tikv.NewTestTiKVStore(rpc, pd, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	keys := [][]byte{[]byte("a"), []byte("z")}
	errCh := make(chan error, 1)
	go func() {
		_, e := store.GetSnapshot(math.MaxUint64).BatchGet(ctx, keys)
		errCh <- e
	}()
	for range 2 {
		select {
		case <-ls.enteredCh:
		case <-time.After(time.Second):
			close(ls.releaseCh)
			t.Fatal("workers did not enter")
		}
	}
	cancel()
	select {
	case e := <-errCh:
		require.ErrorIs(t, e, context.Canceled)
	case <-time.After(time.Second):
		close(ls.releaseCh)
		t.Fatal("BatchGet did not return after cancel")
	}
	keys[0][0] = 'b'
	keys[1][0] = 'y'
	close(ls.releaseCh)
	got := []string{<-ls.seen, <-ls.seen}
	require.ElementsMatch(t, []string{"a -> a", "z -> z"}, got)
}
