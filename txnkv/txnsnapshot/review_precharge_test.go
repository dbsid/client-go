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
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/config/retry"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/internal/resourcecontrol"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/txnkv/transaction"
	"github.com/tikv/client-go/v2/util"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	rc "github.com/tikv/pd/client/resource_group/controller"
)

type reviewChargeStore struct {
	storeID    uint64
	direct, pb int
	prewrite   *kvrpcpb.PrewriteRequest
}

func (s *reviewChargeStore) IsLocal(_ string, id uint64) bool { return id == s.storeID }
func (s *reviewChargeStore) CallPrewriteDirectSync(context.Context, *client.LocalDirectPrewriteReq, *client.LocalDirectPrewriteResp) (bool, error) {
	s.direct++
	return false, nil
}
func (s *reviewChargeStore) Call(_ context.Context, raw []byte, out *tikvpb.BatchCommandsResponse_Response, _ time.Duration) error {
	var req tikvpb.BatchCommandsRequest_Request
	if err := req.Unmarshal(raw); err != nil {
		return err
	}
	p := req.GetPrewrite()
	if p == nil || !p.TryOnePc {
		return fmt.Errorf("expected a single 1PC prewrite, got %T", req.Cmd)
	}
	s.pb++
	s.prewrite = p
	out.Cmd = &tikvpb.BatchCommandsResponse_Response_Prewrite{Prewrite: &kvrpcpb.PrewriteResponse{OnePcCommitTs: p.MinCommitTs}}
	return nil
}

type reviewChargeInterceptor struct {
	rc.ResourceGroupKVInterceptor
	mu               sync.Mutex
	charged, settled []uint64
	reqSizes         []uint64
	replicas         []int64
	pendingPenalty   *rmpb.Consumption
}

func (s *reviewChargeInterceptor) OnRequestWait(_ context.Context, _ string, req rc.RequestInfo) (*rmpb.Consumption, *rmpb.Consumption, time.Duration, uint32, error) {
	s.mu.Lock()
	s.charged = append(s.charged, req.WriteBytes())
	s.reqSizes = append(s.reqSizes, req.RequestSize())
	s.replicas = append(s.replicas, req.ReplicaNumber())
	pen := s.pendingPenalty
	s.pendingPenalty = nil
	s.mu.Unlock()
	return &rmpb.Consumption{}, pen, 0, 7, nil
}
func (s *reviewChargeInterceptor) OnResponseWait(_ context.Context, _ string, req rc.RequestInfo, _ rc.ResponseInfo) (*rmpb.Consumption, time.Duration, error) {
	s.mu.Lock()
	s.settled = append(s.settled, req.WriteBytes())
	s.mu.Unlock()
	return &rmpb.Consumption{}, 0, nil
}
func (s *reviewChargeInterceptor) IsBackgroundRequest(context.Context, string, string) bool {
	return false
}

func TestReviewPrewriteFallbackAccounting(t *testing.T) {
	prevLimit := kv.StoreLimit.Swap(0)
	defer kv.StoreLimit.Store(prevLimit)
	old, enabled := client.ResourceControlInterceptor.Load(), client.ResourceControlSwitch.Load()
	defer client.ResourceControlInterceptor.Store(old)
	defer func() {
		if enabled != nil {
			client.ResourceControlSwitch.Store(enabled)
		} else {
			tikv.DisableResourceControl()
		}
	}()
	tikv.EnableResourceControl()
	for _, tc := range []string{"cold", "warm"} {
		t.Run(tc, func(t *testing.T) {
			mock, cluster, pd, err := testutils.NewMockTiKV("", nil)
			require.NoError(t, err)
			defer mock.Close()
			id, _, _ := testutils.BootstrapWithSingleStore(cluster)
			ls := &reviewChargeStore{storeID: id}
			rpc := client.NewRPCClient(client.WithLocalStore(ls))
			store, err := tikv.NewTestTiKVStore(rpc, pd, nil, nil, 0)
			require.NoError(t, err)
			defer store.Close()
			store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpc)))
			ctx := context.Background()
			if tc == "warm" {
				bo := retry.NewBackofferWithVars(ctx, 5000, nil)
				loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
				require.NoError(t, err)
				_, err = store.GetRegionCache().GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
				require.NoError(t, err)
				require.True(t, store.IsKeyCachedLocalLeaderForWrite([]byte("a")))
			}
			ri := &reviewChargeInterceptor{}
			tikv.SetResourceControlInterceptor(ri)
			txn, err := store.Begin()
			require.NoError(t, err)
			txn.SetEnable1PC(true)
			txn.SetEnableAsyncCommit(true)
			txn.SetResourceGroupName("review")
			require.NoError(t, txn.Set([]byte("a"), []byte("x")))
			require.NoError(t, txn.Set([]byte("secondary"), []byte("y")))
			require.NoError(t, txn.Commit(ctx))
			if tc == "warm" {
				require.Equal(t, 1, ls.direct)
			} else {
				require.Equal(t, 0, ls.direct)
			}
			require.Equal(t, 1, ls.pb)
			require.Equal(t, [][]byte{[]byte("secondary")}, ls.prewrite.Secondaries)
			t.Logf("direct misses=%d protobuf=%d precharged write bytes=%v response request write bytes=%v", ls.direct, ls.pb, ri.charged, ri.settled)
			require.Equal(t, []uint64{22}, ri.settled)
			require.Equal(t, ri.settled, ri.charged, "both paths sent the same protobuf prewrite")
			require.Equal(t, []int64{1}, ri.replicas)
			var expectedWithoutCtx kvrpcpb.PrewriteRequest = *ls.prewrite
			expectedWithoutCtx.Context = nil
			require.Equal(t, []uint64{uint64(expectedWithoutCtx.Size())}, ri.reqSizes)
		})
	}
}

type splitOnFallbackStore struct {
	storeID       uint64
	onDirectSplit func()
	directCalls   atomic.Int32
	pbPrewrites   atomic.Int32
	penaltiesSeen atomic.Int32
}

func (s *splitOnFallbackStore) IsLocal(_ string, id uint64) bool { return id == s.storeID }

func (s *splitOnFallbackStore) CallPrewriteDirectSync(context.Context, *client.LocalDirectPrewriteReq, *client.LocalDirectPrewriteResp) (bool, error) {
	s.directCalls.Add(1)
	if s.onDirectSplit != nil {
		s.onDirectSplit()
	}
	return false, nil
}

func (s *splitOnFallbackStore) Call(_ context.Context, raw []byte, out *tikvpb.BatchCommandsResponse_Response, _ time.Duration) error {
	var req tikvpb.BatchCommandsRequest_Request
	if err := req.Unmarshal(raw); err != nil {
		return err
	}
	if p := req.GetPrewrite(); p != nil {
		s.pbPrewrites.Add(1)
		if p.GetContext().GetResourceControlContext().GetPenalty() != nil {
			s.penaltiesSeen.Add(1)
		}
		out.Cmd = &tikvpb.BatchCommandsResponse_Response_Prewrite{
			Prewrite: &kvrpcpb.PrewriteResponse{MinCommitTs: p.MinCommitTs},
		}
		return nil
	}
	if cm := req.GetCommit(); cm != nil {
		out.Cmd = &tikvpb.BatchCommandsResponse_Response_Commit{
			Commit: &kvrpcpb.CommitResponse{},
		}
		return nil
	}
	return fmt.Errorf("unexpected cmd %T", req.Cmd)
}

func TestReviewPrewriteSplitFallbackDeltaAndExpectedPrevCommitTSFailClosed(t *testing.T) {
	prevLimit := kv.StoreLimit.Swap(0)
	defer kv.StoreLimit.Store(prevLimit)
	old, enabled := client.ResourceControlInterceptor.Load(), client.ResourceControlSwitch.Load()
	defer client.ResourceControlInterceptor.Store(old)
	defer func() {
		if enabled != nil {
			client.ResourceControlSwitch.Store(enabled)
		} else {
			tikv.DisableResourceControl()
		}
	}()
	tikv.EnableResourceControl()

	t.Run("RegionSplitOnFallbackSettlesExactDelta", func(t *testing.T) {
		mock, cluster, pd, err := testutils.NewMockTiKV("", nil)
		require.NoError(t, err)
		defer mock.Close()
		id, _, regionID := testutils.BootstrapWithSingleStore(cluster)

		var store *tikv.KVStore
		ls := &splitOnFallbackStore{
			storeID: id,
			onDirectSplit: func() {
				// Simulate region split occurring before direct prewrite could accept,
				// and invalidate cached region so fallback prewriteMutations splits into 2 batches.
				newRegionID := cluster.AllocID()
				newPeerID := cluster.AllocID()
				cluster.Split(regionID, newRegionID, []byte("m"), []uint64{newPeerID}, newPeerID)
				bo := retry.NewBackofferWithVars(context.Background(), 5000, nil)
				loc, locErr := store.GetRegionCache().LocateKey(bo, []byte("a"))
				if locErr == nil {
					store.GetRegionCache().InvalidateCachedRegion(loc.Region)
				}
			},
		}
		rpc := client.NewRPCClient(client.WithLocalStore(ls))
		defer rpc.Close()
		store, err = tikv.NewTestTiKVStore(rpc, pd, nil, nil, 0)
		require.NoError(t, err)
		defer store.Close()
		store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpc)))

		// Warm single-region cache covering ["a", "z"].
		bo := retry.NewBackofferWithVars(context.Background(), 5000, nil)
		loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
		require.NoError(t, err)
		_, err = store.GetRegionCache().GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
		require.NoError(t, err)

		ri := &reviewChargeInterceptor{pendingPenalty: &rmpb.Consumption{WriteBytes: 10}}
		tikv.SetResourceControlInterceptor(ri)

		txn, err := store.Begin()
		require.NoError(t, err)
		var bgWG sync.WaitGroup
		txn.SetBackgroundGoroutineLifecycleHooks(transaction.LifecycleHooks{
			Pre:  func() { bgWG.Add(1) },
			Post: bgWG.Done,
		})
		txn.SetEnable1PC(true)
		txn.SetEnableAsyncCommit(true)
		txn.SetResourceGroupName("review")
		require.NoError(t, txn.Set([]byte("a"), []byte("x")))
		require.NoError(t, txn.Set([]byte("z"), []byte("y")))
		require.NoError(t, txn.Commit(context.Background()))
		// Wait for background async-commit secondary phase before asserting RC totals or closing store.
		bgWG.Wait()

		require.Equal(t, int32(1), ls.directCalls.Load())
		require.Equal(t, int32(2), ls.pbPrewrites.Load(), "fallback must split into 2 region prewrites")
		require.Equal(t, int32(1), ls.penaltiesSeen.Load(), "penalty must be sent at most once across split shards")

		ri.mu.Lock()
		defer ri.mu.Unlock()
		var sumCharged, sumSettled uint64
		for _, v := range ri.charged {
			sumCharged += v
		}
		for _, v := range ri.settled {
			sumSettled += v
		}
		require.Equal(t, sumSettled, sumCharged, "cumulative precharged + split delta bytes must equal settled bytes")
	})

	t.Run("ExpectedPrevCommitTSNeverFallsBackToUncheckedPrewrite", func(t *testing.T) {
		mock, cluster, pd, err := testutils.NewMockTiKV("", nil)
		require.NoError(t, err)
		defer mock.Close()
		id, _, _ := testutils.BootstrapWithSingleStore(cluster)
		ls := &reviewChargeStore{storeID: id}
		rpc := client.NewRPCClient(client.WithLocalStore(ls))
		defer rpc.Close()
		store, err := tikv.NewTestTiKVStore(rpc, pd, nil, nil, 0)
		require.NoError(t, err)
		defer store.Close()
		store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpc)))

		bo := retry.NewBackofferWithVars(context.Background(), 5000, nil)
		loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
		require.NoError(t, err)
		_, err = store.GetRegionCache().GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
		require.NoError(t, err)

		ri := &reviewChargeInterceptor{}
		tikv.SetResourceControlInterceptor(ri)

		txn, err := store.Begin()
		require.NoError(t, err)
		txn.SetEnable1PC(true)
		txn.SetResourceGroupName("review")
		txn.SetExpectedPrevCommitTS([]byte("a"), 55)
		require.NoError(t, txn.Set([]byte("a"), []byte("x")))
		err = txn.Commit(context.Background())
		require.Error(t, err)
		var conflictErr *tikverr.ErrWriteConflict
		require.ErrorAs(t, err, &conflictErr, "must fail closed with ErrWriteConflict instead of falling back")
		require.Equal(t, 1, ls.direct)
		require.Equal(t, 0, ls.pb, "must NEVER send unchecked protobuf prewrite when ExpectedPrevCommitTS != 0")
	})
}

type placementStore struct {
	reviewChargeStore
	refresh func()
}

func (s *placementStore) CallPrewriteDirectSync(context.Context, *client.LocalDirectPrewriteReq, *client.LocalDirectPrewriteResp) (bool, error) {
	s.direct++
	s.refresh()
	return false, nil
}

type placementProbe struct {
	reviewChargeInterceptor
	cm             sync.Mutex
	calc           rc.KVCalculator
	paid, actual   rmpb.Consumption
	servedReplicas []int64
}

func (s *placementProbe) OnRequestWait(ctx context.Context, group string, req rc.RequestInfo) (*rmpb.Consumption, *rmpb.Consumption, time.Duration, uint32, error) {
	s.cm.Lock()
	defer s.cm.Unlock()
	s.calc.BeforeKVRequest(&s.paid, req)
	return s.reviewChargeInterceptor.OnRequestWait(ctx, group, req)
}

func (s *placementProbe) OnResponseWait(ctx context.Context, group string, req rc.RequestInfo, resp rc.ResponseInfo) (*rmpb.Consumption, time.Duration, error) {
	s.cm.Lock()
	defer s.cm.Unlock()
	s.calc.AfterKVRequest(&s.paid, req, resp)
	s.calc.BeforeKVRequest(&s.actual, req)
	s.calc.AfterKVRequest(&s.actual, req, resp)
	s.servedReplicas = append(s.servedReplicas, req.ReplicaNumber())
	return s.reviewChargeInterceptor.OnResponseWait(ctx, group, req, resp)
}

func (s *placementProbe) ReportConsumption(_ string, delta *rmpb.Consumption) {
	if delta == nil {
		return
	}
	s.cm.Lock()
	defer s.cm.Unlock()
	s.paid.RRU += delta.RRU
	s.paid.WRU += delta.WRU
	s.paid.ReadBytes += delta.ReadBytes
	s.paid.WriteBytes += delta.WriteBytes
	s.paid.TotalCpuTimeMs += delta.TotalCpuTimeMs
	s.paid.SqlLayerCpuTimeMs += delta.SqlLayerCpuTimeMs
	s.paid.KvReadRpcCount += delta.KvReadRpcCount
	s.paid.KvWriteRpcCount += delta.KvWriteRpcCount
	s.paid.ReadCrossAzTrafficBytes += delta.ReadCrossAzTrafficBytes
	s.paid.WriteCrossAzTrafficBytes += delta.WriteCrossAzTrafficBytes
	s.paid.TikvRUV2 += delta.TikvRUV2
	s.paid.TidbRUV2 += delta.TidbRUV2
	s.paid.TiflashRUV2 += delta.TiflashRUV2
}

func TestAuditReplicaRefresh(t *testing.T) {
	prevLimit := kv.StoreLimit.Swap(0)
	defer kv.StoreLimit.Store(prevLimit)
	old, enabled := client.ResourceControlInterceptor.Load(), client.ResourceControlSwitch.Load()
	defer client.ResourceControlInterceptor.Store(old)
	defer func() {
		if enabled != nil {
			client.ResourceControlSwitch.Store(enabled)
		} else {
			tikv.DisableResourceControl()
		}
	}()
	tikv.EnableResourceControl()
	for _, n := range []int{1, 3} {
		t.Run(fmt.Sprintf("1-to-%d", n), func(t *testing.T) {
			mock, cluster, pd, err := testutils.NewMockTiKV("", nil)
			require.NoError(t, err)
			defer mock.Close()
			id, _, region := testutils.BootstrapWithSingleStore(cluster)
			ls := &placementStore{reviewChargeStore: reviewChargeStore{storeID: id}}
			rpc := client.NewRPCClient(client.WithLocalStore(ls))
			defer rpc.Close()
			store, err := tikv.NewTestTiKVStore(rpc, pd, nil, nil, 0)
			require.NoError(t, err)
			defer store.Close()
			store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpc)))
			ctx := context.Background()
			bo := retry.NewBackofferWithVars(ctx, 5000, nil)
			loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
			require.NoError(t, err)
			_, err = store.GetRegionCache().GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
			require.NoError(t, err)
			require.True(t, store.IsKeyCachedLocalLeaderForWrite([]byte("a")))
			ls.refresh = func() {
				for i := 1; i < n; i++ {
					added := cluster.AllocID()
					cluster.AddStore(added, fmt.Sprintf("store%d", added))
					cluster.AddPeer(region, added, cluster.AllocID())
				}
				store.GetRegionCache().InvalidateCachedRegion(loc.Region)
			}
			ri := &placementProbe{calc: rc.KVCalculator{RUConfig: rc.DefaultRUConfig()}}
			tikv.SetResourceControlInterceptor(ri)
			tx, err := store.Begin()
			require.NoError(t, err)
			tx.SetEnable1PC(true)
			tx.SetEnableAsyncCommit(true)
			tx.SetResourceGroupName("review")
			require.NoError(t, tx.Set([]byte("a"), []byte("x")))
			require.NoError(t, tx.Commit(ctx))
			require.Equal(t, 1, ls.direct)
			require.Equal(t, 1, ls.pb)
			t.Logf("directMiss=%d sent=%d chargedBytes=%v chargedReplicas=%v settledBytes=%v settledReplicas=%v paidRPC=%g wantedRPC=%g paidWRU=%.10g wantedWRU=%.10g", ls.direct, ls.pb, ri.charged, ri.replicas, ri.settled, ri.servedReplicas, float64(ri.paid.KvWriteRpcCount), float64(ri.actual.KvWriteRpcCount), ri.paid.WRU, ri.actual.WRU)
			require.Equal(t, []int64{int64(n)}, ri.servedReplicas)
			if ri.paid.KvWriteRpcCount != ri.actual.KvWriteRpcCount || ri.paid.WRU != ri.actual.WRU {
				t.Error("per-physical-RPC accounting mismatch")
			}
		})
	}
}

type hookAwareDirectStore struct {
	reviewChargeStore
	fn func(ctx context.Context, req *client.LocalDirectPrewriteReq, resp *client.LocalDirectPrewriteResp) (bool, error)
}

func (s *hookAwareDirectStore) CallPrewriteDirectSync(
	ctx context.Context,
	req *client.LocalDirectPrewriteReq,
	resp *client.LocalDirectPrewriteResp,
) (bool, error) {
	s.direct++
	return s.fn(ctx, req, resp)
}

type configurableDirectRCInterceptor struct {
	rc.ResourceGroupKVInterceptor
	mu        sync.Mutex
	waitCalls int
	respCalls int
	penalty   *rmpb.Consumption
	prio      uint32
	waitErr   error
}

func (i *configurableDirectRCInterceptor) OnRequestWait(
	_ context.Context, _ string, _ rc.RequestInfo,
) (*rmpb.Consumption, *rmpb.Consumption, time.Duration, uint32, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.waitCalls++
	if i.waitErr != nil {
		return nil, nil, 0, 0, i.waitErr
	}
	return &rmpb.Consumption{}, i.penalty, 0, i.prio, nil
}

func (i *configurableDirectRCInterceptor) OnResponseWait(
	_ context.Context, _ string, _ rc.RequestInfo, _ rc.ResponseInfo,
) (*rmpb.Consumption, time.Duration, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.respCalls++
	return &rmpb.Consumption{}, 0, nil
}

func (i *configurableDirectRCInterceptor) IsBackgroundRequest(context.Context, string, string) bool {
	return false
}

func TestReviewDirectPrewriteRunBeforeSubmitPopulatesPriorityPenaltyAndHonorsThrottle(t *testing.T) {
	prevLimit := kv.StoreLimit.Swap(0)
	defer kv.StoreLimit.Store(prevLimit)
	old, enabled := client.ResourceControlInterceptor.Load(), client.ResourceControlSwitch.Load()
	defer client.ResourceControlInterceptor.Store(old)
	defer func() {
		if enabled != nil {
			client.ResourceControlSwitch.Store(enabled)
		} else {
			tikv.DisableResourceControl()
		}
	}()
	tikv.EnableResourceControl()

	setupWarmedStore := func(t *testing.T, fn func(context.Context, *client.LocalDirectPrewriteReq, *client.LocalDirectPrewriteResp) (bool, error)) (*tikv.KVStore, *hookAwareDirectStore) {
		mock, cluster, pd, err := testutils.NewMockTiKV("", nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = mock.Close() })
		id, _, _ := testutils.BootstrapWithSingleStore(cluster)
		ls := &hookAwareDirectStore{
			reviewChargeStore: reviewChargeStore{storeID: id},
			fn:                fn,
		}
		rpc := client.NewRPCClient(client.WithLocalStore(ls))
		t.Cleanup(func() { _ = rpc.Close() })
		store, err := tikv.NewTestTiKVStore(rpc, pd, nil, nil, 0)
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.Close() })
		store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpc)))

		bo := retry.NewBackofferWithVars(context.Background(), 5000, nil)
		loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
		require.NoError(t, err)
		_, err = store.GetRegionCache().GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
		require.NoError(t, err)
		require.True(t, store.IsKeyCachedLocalLeaderForWrite([]byte("a")))
		return store, ls
	}

	t.Run("PopulatesPriorityAndPenaltyAtSubmit", func(t *testing.T) {
		var (
			seenPriority uint64
			seenPenaltyW float64
		)
		store, ls := setupWarmedStore(t, func(_ context.Context, req *client.LocalDirectPrewriteReq, resp *client.LocalDirectPrewriteResp) (bool, error) {
			hook, ok := any(req).(interface{ RunBeforeSubmit() error })
			require.True(t, ok, "LocalDirectPrewriteReq must expose RunBeforeSubmit() method")
			require.Zero(t, req.OverridePriority)
			require.Zero(t, req.PenaltyWriteBytes)
			require.NoError(t, hook.RunBeforeSubmit())
			seenPriority = req.OverridePriority
			seenPenaltyW = req.PenaltyWriteBytes
			resp.OnePcCommitTS = req.MinCommitTS
			return true, nil
		})
		ri := &configurableDirectRCInterceptor{
			penalty: &rmpb.Consumption{WriteBytes: 64},
			prio:    16,
		}
		tikv.SetResourceControlInterceptor(ri)

		tx, err := store.Begin()
		require.NoError(t, err)
		tx.SetEnable1PC(true)
		tx.SetResourceGroupName("review")
		require.NoError(t, tx.Set([]byte("a"), []byte("x")))
		require.NoError(t, tx.Commit(context.Background()))
		require.Equal(t, 1, ls.direct)
		require.Equal(t, 0, ls.pb)
		require.Equal(t, uint64(16), seenPriority)
		require.Equal(t, float64(64), seenPenaltyW)
		require.Equal(t, 1, ri.waitCalls)
		require.Equal(t, 1, ri.respCalls)
	})

	t.Run("AbortsBeforeSubmitOnThrottle", func(t *testing.T) {
		throttleErr := errors.New("resource group throttled")
		var submitted atomic.Bool
		store, ls := setupWarmedStore(t, func(_ context.Context, req *client.LocalDirectPrewriteReq, _ *client.LocalDirectPrewriteResp) (bool, error) {
			hook := any(req).(interface{ RunBeforeSubmit() error })
			if err := hook.RunBeforeSubmit(); err != nil {
				return true, client.WrapLocalPreSubmitError(err)
			}
			submitted.Store(true)
			return true, nil
		})
		ri := &configurableDirectRCInterceptor{waitErr: throttleErr}
		tikv.SetResourceControlInterceptor(ri)

		tx, err := store.Begin()
		require.NoError(t, err)
		tx.SetEnable1PC(true)
		tx.SetResourceGroupName("review")
		require.NoError(t, tx.Set([]byte("a"), []byte("x")))
		err = tx.Commit(context.Background())
		require.ErrorIs(t, err, throttleErr)
		require.False(t, tikverr.IsErrorUndetermined(err))
		require.False(t, submitted.Load())
		require.Equal(t, 1, ls.direct)
		require.Equal(t, 0, ls.pb)
		require.Equal(t, 1, ri.waitCalls)
		require.Equal(t, 0, ri.respCalls)
	})

	t.Run("PostSubmitUndeterminedRecordsPreRequestRC", func(t *testing.T) {
		for _, callHook := range []bool{true, false} {
			t.Run(fmt.Sprintf("callHook=%v", callHook), func(t *testing.T) {
				postSubmitErr := errors.New("lost callback after raft submit")
				store, ls := setupWarmedStore(t, func(_ context.Context, req *client.LocalDirectPrewriteReq, _ *client.LocalDirectPrewriteResp) (bool, error) {
					if callHook {
						require.NoError(t, req.RunBeforeSubmit())
					}
					return true, postSubmitErr
				})
				ri := &configurableDirectRCInterceptor{prio: 16}
				tikv.SetResourceControlInterceptor(ri)

				tx, err := store.Begin()
				require.NoError(t, err)
				tx.SetEnable1PC(true)
				tx.SetResourceGroupName("review")
				require.NoError(t, tx.Set([]byte("a"), []byte("x")))
				err = tx.Commit(context.Background())
				require.True(t, tikverr.IsErrorUndetermined(err))
				require.Equal(t, 1, ls.direct)
				require.Equal(t, 0, ls.pb)
				require.Equal(t, 1, ri.waitCalls)
			})
		}
	})
}

type boundedPrewriteProbe struct {
	reviewChargeInterceptor
	cm               sync.Mutex
	calc             rc.KVCalculator
	maxResponses     int
	settledResponses int
	paid, baseline   rmpb.Consumption
	servedReplicas   []int64
}

func (p *boundedPrewriteProbe) OnRequestWait(ctx context.Context, group string, req rc.RequestInfo) (*rmpb.Consumption, *rmpb.Consumption, time.Duration, uint32, error) {
	p.cm.Lock()
	defer p.cm.Unlock()
	if p.settledResponses < p.maxResponses {
		p.calc.BeforeKVRequest(&p.paid, req)
	}
	return p.reviewChargeInterceptor.OnRequestWait(ctx, group, req)
}

func (p *boundedPrewriteProbe) OnResponseWait(ctx context.Context, group string, req rc.RequestInfo, resp rc.ResponseInfo) (*rmpb.Consumption, time.Duration, error) {
	p.cm.Lock()
	defer p.cm.Unlock()
	if p.settledResponses < p.maxResponses {
		p.settledResponses++
		p.calc.AfterKVRequest(&p.paid, req, resp)
		p.calc.BeforeKVRequest(&p.baseline, req)
		p.calc.AfterKVRequest(&p.baseline, req, resp)
		p.servedReplicas = append(p.servedReplicas, req.ReplicaNumber())
	}
	return p.reviewChargeInterceptor.OnResponseWait(ctx, group, req, resp)
}

func (p *boundedPrewriteProbe) ReportConsumption(_ string, delta *rmpb.Consumption) {
	if delta == nil {
		return
	}
	p.cm.Lock()
	defer p.cm.Unlock()
	if p.settledResponses < p.maxResponses {
		p.paid.RRU += delta.RRU
		p.paid.WRU += delta.WRU
		p.paid.ReadBytes += delta.ReadBytes
		p.paid.WriteBytes += delta.WriteBytes
		p.paid.TotalCpuTimeMs += delta.TotalCpuTimeMs
		p.paid.SqlLayerCpuTimeMs += delta.SqlLayerCpuTimeMs
		p.paid.KvReadRpcCount += delta.KvReadRpcCount
		p.paid.KvWriteRpcCount += delta.KvWriteRpcCount
		p.paid.ReadCrossAzTrafficBytes += delta.ReadCrossAzTrafficBytes
		p.paid.WriteCrossAzTrafficBytes += delta.WriteCrossAzTrafficBytes
		p.paid.TikvRUV2 += delta.TikvRUV2
		p.paid.TidbRUV2 += delta.TidbRUV2
		p.paid.TiflashRUV2 += delta.TiflashRUV2
	}
}

func TestReviewPrewriteTwoShardSplitReplicaRefresh3To5ExactWRU(t *testing.T) {
	prevLimit := kv.StoreLimit.Swap(0)
	defer kv.StoreLimit.Store(prevLimit)
	old, enabled := client.ResourceControlInterceptor.Load(), client.ResourceControlSwitch.Load()
	defer client.ResourceControlInterceptor.Store(old)
	defer func() {
		if enabled != nil {
			client.ResourceControlSwitch.Store(enabled)
		} else {
			tikv.DisableResourceControl()
		}
	}()
	tikv.EnableResourceControl()

	mock, cluster, pd, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	defer mock.Close()

	storeIDs := make([]uint64, 5)
	for i := range storeIDs {
		storeIDs[i] = cluster.AllocID()
		cluster.AddStore(storeIDs[i], fmt.Sprintf("store%d", i+1))
	}
	initPeers := []uint64{cluster.AllocID(), cluster.AllocID(), cluster.AllocID()}
	region1 := cluster.AllocID()
	cluster.Bootstrap(region1, storeIDs[:3], initPeers, initPeers[0])

	var store *tikv.KVStore
	ls := &splitOnFallbackStore{
		storeID: storeIDs[0],
		onDirectSplit: func() {
			// Add 2 peers (stores 4 & 5) to region 1 -> 5 replicas total, then split
			// at "m" into a 5-replica right shard also led by local store 1.
			cluster.AddPeer(region1, storeIDs[3], cluster.AllocID())
			cluster.AddPeer(region1, storeIDs[4], cluster.AllocID())
			region2 := cluster.AllocID()
			r2Peers := []uint64{
				cluster.AllocID(),
				cluster.AllocID(),
				cluster.AllocID(),
				cluster.AllocID(),
				cluster.AllocID(),
			}
			cluster.Split(region1, region2, []byte("m"), r2Peers, r2Peers[0])
			bo := retry.NewBackofferWithVars(context.Background(), 5000, nil)
			if loc, locErr := store.GetRegionCache().LocateKey(bo, []byte("a")); locErr == nil {
				store.GetRegionCache().InvalidateCachedRegion(loc.Region)
			}
		},
	}
	rpc := client.NewRPCClient(client.WithLocalStore(ls))
	defer rpc.Close()
	store, err = tikv.NewTestTiKVStore(rpc, pd, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()
	store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpc)))

	ctx := context.Background()
	bo := retry.NewBackofferWithVars(ctx, 5000, nil)
	loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	_, err = store.GetRegionCache().GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
	require.NoError(t, err)
	require.True(t, store.IsKeyCachedLocalLeaderForWrite([]byte("a")))

	probe := &boundedPrewriteProbe{
		calc:         rc.KVCalculator{RUConfig: rc.DefaultRUConfig()},
		maxResponses: 2,
	}
	tikv.SetResourceControlInterceptor(probe)

	tx, err := store.Begin()
	require.NoError(t, err)
	var bgWG sync.WaitGroup
	tx.SetBackgroundGoroutineLifecycleHooks(transaction.LifecycleHooks{
		Pre:  func() { bgWG.Add(1) },
		Post: bgWG.Done,
	})
	tx.SetEnable1PC(true)
	tx.SetResourceGroupName("review")
	require.NoError(t, tx.Set([]byte("a"), []byte("v1")))
	require.NoError(t, tx.Set([]byte("z"), []byte("v2")))
	require.NoError(t, tx.Commit(ctx))
	bgWG.Wait()

	require.Equal(t, int32(1), ls.directCalls.Load())
	require.Equal(t, int32(2), ls.pbPrewrites.Load())
	require.Equal(t, []int64{5, 5}, probe.servedReplicas)
	require.Equal(t, float64(2), probe.paid.KvWriteRpcCount)
	require.Equal(t, probe.baseline.KvWriteRpcCount, probe.paid.KvWriteRpcCount)
	require.Equal(t, float64(8), probe.paid.WriteBytes)
	require.Equal(t, probe.baseline.WriteBytes, probe.paid.WriteBytes)
	require.InDelta(t, 17.0390625, probe.baseline.WRU, 1e-12)
	require.InDelta(t, probe.baseline.WRU, probe.paid.WRU, 1e-12)
}


type auditTxnCapProvider struct{ rc.ResourceGroupProvider }

func (auditTxnCapProvider) Get(context.Context, []byte, ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	return &meta_storagepb.GetResponse{}, nil
}

func (auditTxnCapProvider) GetResourceGroup(_ context.Context, name string, _ ...pd.GetResourceGroupOption) (*rmpb.ResourceGroup, error) {
	return &rmpb.ResourceGroup{
		Name: name,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   7,
					BurstLimit: 0,
				},
			},
		},
	}, nil
}

func TestAuditPrewriteTransactionLimiterAdmission(t *testing.T) {
	prevLimit := kv.StoreLimit.Swap(0)
	defer kv.StoreLimit.Store(prevLimit)
	old, enabled := client.ResourceControlInterceptor.Load(), client.ResourceControlSwitch.Load()
	defer client.ResourceControlInterceptor.Store(old)
	defer func() {
		if enabled != nil {
			client.ResourceControlSwitch.Store(enabled)
		} else {
			tikv.DisableResourceControl()
		}
	}()
	tikv.EnableResourceControl()
	for _, p := range [][2]int{{1, 1}, {1, 3}, {3, 1}, {3, 3}} {
		t.Run(fmt.Sprintf("%d-to-%d", p[0], p[1]), func(t *testing.T) {
			mock, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
			require.NoError(t, err)
			defer mock.Close()
			id, _, region := testutils.BootstrapWithSingleStore(cluster)
			var peers []uint64
			add := func() {
				storeID := cluster.AllocID()
				peerID := cluster.AllocID()
				cluster.AddStore(storeID, fmt.Sprintf("store%d", storeID))
				cluster.AddPeer(region, storeID, peerID)
				peers = append(peers, peerID)
			}
			for i := 1; i < p[0]; i++ {
				add()
			}
			ls := &hookAwareDirectStore{reviewChargeStore: reviewChargeStore{storeID: id}}
			rpc := client.NewRPCClient(client.WithLocalStore(ls))
			defer rpc.Close()
			store, err := tikv.NewTestTiKVStore(rpc, pdClient, nil, nil, 0)
			require.NoError(t, err)
			defer store.Close()
			store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpc)))
			rd := util.NewRUDetails()
			ctx := context.WithValue(context.Background(), util.RUDetailsCtxKey, rd)
			bo := retry.NewBackofferWithVars(ctx, 5000, nil)
			loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
			require.NoError(t, err)
			_, err = store.GetRegionCache().GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
			require.NoError(t, err)
			require.True(t, store.IsKeyCachedLocalLeaderForWrite([]byte("a")))
			for i := p[0]; i < p[1]; i++ {
				add()
			}
			for i := p[0]; i > p[1]; i-- {
				cluster.RemovePeer(region, peers[i-2])
			}
			ls.fn = func(_ context.Context, req *client.LocalDirectPrewriteReq, _ *client.LocalDirectPrewriteResp) (bool, error) {
				if err := req.RunBeforeSubmit(); err != nil {
					return true, err
				}
				store.GetRegionCache().InvalidateCachedRegion(loc.Region)
				return false, nil
			}
			ctrl, err := rc.NewResourceGroupController(ctx, 1, auditTxnCapProvider{}, nil, 0)
			require.NoError(t, err)
			tikv.SetResourceControlInterceptor(ctrl)
			tx, err := store.Begin()
			require.NoError(t, err)
			tx.SetEnable1PC(true)
			tx.SetEnableAsyncCommit(true)
			tx.SetResourceGroupName("review")
			require.NoError(t, tx.Set([]byte("a"), []byte("x")))
			require.NoError(t, tx.Commit(ctx))
			require.Equal(t, 1, ls.direct)
			require.Equal(t, 1, ls.pb)
			calc := rc.KVCalculator{RUConfig: ctrl.GetConfig()}
			var baseline rmpb.Consumption
			calc.BeforeKVRequest(&baseline, resourcecontrol.NewRequestInfo(3, id, int64(p[1]), false))
			require.InDelta(t, baseline.WRU, rd.WRU(), 1e-12)
			next := resourcecontrol.NewRequestInfo(3, id, 2, false)
			calc.BeforeKVRequest(&baseline, next)
			nextCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
			defer cancel()
			_, _, _, _, err = ctrl.OnRequestWait(nextCtx, "review", next)
			require.Equal(t, baseline.WRU <= 7, err == nil)
		})
	}
}


type auditVariableTxnCapProvider struct {
	rc.ResourceGroupProvider
	limit uint64
}

func (auditVariableTxnCapProvider) Get(context.Context, []byte, ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	return &meta_storagepb.GetResponse{}, nil
}

func (p auditVariableTxnCapProvider) GetResourceGroup(_ context.Context, name string, _ ...pd.GetResourceGroupOption) (*rmpb.ResourceGroup, error) {
	return &rmpb.ResourceGroup{
		Name: name,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   p.limit,
					BurstLimit: 0,
				},
			},
		},
	}, nil
}

func TestAuditDirectPrewriteOutcomeLifecycle(t *testing.T) {
	prevLimit := kv.StoreLimit.Swap(0)
	defer kv.StoreLimit.Store(prevLimit)
	old, enabled := client.ResourceControlInterceptor.Load(), client.ResourceControlSwitch.Load()
	defer client.ResourceControlInterceptor.Store(old)
	defer func() {
		if enabled != nil {
			client.ResourceControlSwitch.Store(enabled)
		} else {
			tikv.DisableResourceControl()
		}
	}()
	tikv.EnableResourceControl()
	for _, mode := range []string{"success", "invalid", "postErr", "postCancel", "preCancel", "preDeadline", "miss", "expandShort"} {
		p := [2]int{1, 1}
		limit := uint64(3)
		if mode == "expandShort" {
			p[1] = 3
		}
		t.Run(mode, func(t *testing.T) {
			mock, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
			require.NoError(t, err)
			defer mock.Close()
			id, _, region := testutils.BootstrapWithSingleStore(cluster)
			var peers []uint64
			add := func() {
				storeID := cluster.AllocID()
				peerID := cluster.AllocID()
				cluster.AddStore(storeID, fmt.Sprintf("store%d", storeID))
				cluster.AddPeer(region, storeID, peerID)
				peers = append(peers, peerID)
			}
			for i := 1; i < p[0]; i++ {
				add()
			}
			ls := &hookAwareDirectStore{reviewChargeStore: reviewChargeStore{storeID: id}}
			rpc := client.NewRPCClient(client.WithLocalStore(ls))
			defer rpc.Close()
			store, err := tikv.NewTestTiKVStore(rpc, pdClient, nil, nil, 0)
			require.NoError(t, err)
			defer store.Close()
			store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpc)))
			rd := util.NewRUDetails()
			baseCtx := context.WithValue(context.Background(), util.RUDetailsCtxKey, rd)
			bo := retry.NewBackofferWithVars(baseCtx, 5000, nil)
			loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
			require.NoError(t, err)
			_, err = store.GetRegionCache().GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
			require.NoError(t, err)
			require.True(t, store.IsKeyCachedLocalLeaderForWrite([]byte("a")))
			for i := p[0]; i < p[1]; i++ {
				add()
			}
			for i := p[0]; i > p[1]; i-- {
				cluster.RemovePeer(region, peers[i-2])
			}
			commitCtx, cancel := context.WithTimeout(baseCtx, 120*time.Millisecond)
			defer cancel()
			ls.fn = func(_ context.Context, req *client.LocalDirectPrewriteReq, resp *client.LocalDirectPrewriteResp) (bool, error) {
				if err := req.RunBeforeSubmit(); err != nil {
					return true, err
				}
				switch mode {
				case "success":
					resp.OnePcCommitTS = req.MinCommitTS
					return true, nil
				case "invalid":
					return true, nil
				case "postErr":
					return true, errors.New("post-submit")
				case "postCancel":
					cancel()
					return true, context.Canceled
				case "preCancel":
					cancel()
					return true, client.WrapLocalPreSubmitError(context.Canceled)
				case "preDeadline":
					return true, client.WrapLocalPreSubmitError(context.DeadlineExceeded)
				}
				store.GetRegionCache().InvalidateCachedRegion(loc.Region)
				return false, nil
			}
			ctrl, err := rc.NewResourceGroupController(baseCtx, 1, auditVariableTxnCapProvider{limit: limit}, nil, 0)
			require.NoError(t, err)
			tikv.SetResourceControlInterceptor(ctrl)
			tx, err := store.Begin()
			require.NoError(t, err)
			tx.SetEnable1PC(true)
			tx.SetEnableAsyncCommit(true)
			tx.SetResourceGroupName("review")
			require.NoError(t, tx.Set([]byte("a"), []byte("x")))

			err = tx.Commit(commitCtx)
			calc := rc.KVCalculator{RUConfig: ctrl.GetConfig()}
			var want rmpb.Consumption
			abortedBeforeWrite := mode == "preCancel" || mode == "preDeadline" || mode == "expandShort"
			if !abortedBeforeWrite {
				calc.BeforeKVRequest(&want, resourcecontrol.NewRequestInfo(3, id, 1, false))
			}
			if mode == "success" || mode == "miss" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			require.Equal(t, 1, ls.direct)
			require.InDelta(t, want.WRU, rd.WRU(), 1e-5)

			// Probe limiter balance with a 1-replica write (~1.7029 WRU) under cap=3:
			// - if 0 WRU was spent (preCancel, preDeadline, expandShort), 1.7029 <= 3 is admitted!
			// - if 1.7029 WRU was spent (success, postErr, postCancel, miss), 1.7029 + 1.7029 = 3.4058 > 3 is throttled!
			probeReq := resourcecontrol.NewRequestInfo(3, id, 1, false)
			probeCtx, probeCancel := context.WithTimeout(baseCtx, 25*time.Millisecond)
			defer probeCancel()
			_, _, _, _, probeErr := ctrl.OnRequestWait(probeCtx, "review", probeReq)
			require.Equal(t, abortedBeforeWrite, probeErr == nil)
		})
	}
}


type auditTxnJSONProvider struct {
	auditVariableTxnCapProvider
	jsonCfg string
}

func (p auditTxnJSONProvider) Get(context.Context, []byte, ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	return &meta_storagepb.GetResponse{Kvs: []*meta_storagepb.KeyValue{{Value: []byte(p.jsonCfg)}}}, nil
}

type auditHookSplitStore struct {
	*splitOnFallbackStore
	primary atomic.Int32
}

func (s *auditHookSplitStore) Call(ctx context.Context, raw []byte, out *tikvpb.BatchCommandsResponse_Response, d time.Duration) error {
	var req tikvpb.BatchCommandsRequest_Request
	if err := req.Unmarshal(raw); err != nil {
		return err
	}
	if p := req.GetPrewrite(); p != nil {
		for _, m := range p.Mutations {
			if string(m.Key) == "a" {
				s.primary.Add(1)
			}
		}
	}
	return s.splitOnFallbackStore.Call(ctx, raw, out, d)
}

func (s *auditHookSplitStore) CallPrewriteDirectSync(ctx context.Context, req *client.LocalDirectPrewriteReq, resp *client.LocalDirectPrewriteResp) (bool, error) {
	if err := req.RunBeforeSubmit(); err != nil {
		return true, client.WrapLocalPreSubmitError(err)
	}
	return s.splitOnFallbackStore.CallPrewriteDirectSync(ctx, req, resp)
}

func TestAuditR6FTransactionSplitExpansionExactRoute(t *testing.T) {
	defer config.UpdateGlobal(func(c *config.Config) { c.CommitterConcurrency = 1 })()
	prevLimit := kv.StoreLimit.Swap(0)
	defer kv.StoreLimit.Store(prevLimit)
	old, enabled := client.ResourceControlInterceptor.Load(), client.ResourceControlSwitch.Load()
	defer client.ResourceControlInterceptor.Store(old)
	defer func() {
		if enabled != nil {
			client.ResourceControlSwitch.Store(enabled)
		} else {
			tikv.DisableResourceControl()
		}
	}()
	tikv.EnableResourceControl()
	fastWaitJSON := `{"ltb-token-rpc-max-delay":"2ms","token-rpc-params":{"wait-retry-interval":"2ms","wait-retry-times":1}}`
	for _, p := range []struct {
		size  int
		limit uint64
		want  int32
	}{{990, 8, 0}, {1331, 9, 1}} {
		t.Run(fmt.Sprint(p.size), func(t *testing.T) {
			mock, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
			require.NoError(t, err)
			defer mock.Close()
			id, _, region := testutils.BootstrapWithSingleStore(cluster)
			ls := &auditHookSplitStore{splitOnFallbackStore: &splitOnFallbackStore{storeID: id}}
			rpc := client.NewRPCClient(client.WithLocalStore(ls))
			defer rpc.Close()
			store, err := tikv.NewTestTiKVStore(rpc, pdClient, nil, nil, 0)
			require.NoError(t, err)
			defer store.Close()
			store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpc)))
			rd := util.NewRUDetails()
			ctx := context.WithValue(context.Background(), util.RUDetailsCtxKey, rd)
			bo := retry.NewBackofferWithVars(ctx, 5000, nil)
			loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
			require.NoError(t, err)
			_, err = store.GetRegionCache().GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
			require.NoError(t, err)
			require.True(t, store.IsKeyCachedLocalLeaderForWrite([]byte("a")))
			ls.onDirectSplit = func() {
				for i := 1; i < 3; i++ {
					sid := cluster.AllocID()
					cluster.AddStore(sid, fmt.Sprintf("store%d", sid))
					cluster.AddPeer(region, sid, cluster.AllocID())
				}
				peers := []uint64{cluster.AllocID(), cluster.AllocID(), cluster.AllocID()}
				cluster.Split(region, cluster.AllocID(), []byte("m"), peers, peers[0])
				store.GetRegionCache().InvalidateCachedRegion(loc.Region)
			}
			ctrl, err := rc.NewResourceGroupController(ctx, 1, auditTxnJSONProvider{
				auditVariableTxnCapProvider: auditVariableTxnCapProvider{limit: p.limit},
				jsonCfg:                     fastWaitJSON,
			}, nil, 0)
			require.NoError(t, err)
			tikv.SetResourceControlInterceptor(ctrl)
			tx, err := store.Begin()
			require.NoError(t, err)
			var wg sync.WaitGroup
			tx.SetBackgroundGoroutineLifecycleHooks(transaction.LifecycleHooks{Pre: func() { wg.Add(1) }, Post: wg.Done})
			tx.SetEnable1PC(true)
			tx.SetResourceGroupName("review")
			require.NoError(t, tx.Set([]byte("a"), make([]byte, p.size-2)))
			require.NoError(t, tx.Set([]byte("z"), []byte("xyz")))
			err = tx.Commit(ctx)
			wg.Wait()
			require.Error(t, err)
			require.Equal(t, int32(1), ls.directCalls.Load())
			require.Equal(t, p.want, ls.primary.Load())
		})
	}
}

func TestAuditR6FTransactionUnrefundableConfigBypassesPrecharge(t *testing.T) {
	prevLimit := kv.StoreLimit.Swap(0)
	defer kv.StoreLimit.Store(prevLimit)
	old, enabled := client.ResourceControlInterceptor.Load(), client.ResourceControlSwitch.Load()
	defer client.ResourceControlInterceptor.Store(old)
	defer func() {
		if enabled != nil {
			client.ResourceControlSwitch.Store(enabled)
		} else {
			tikv.DisableResourceControl()
		}
	}()
	tikv.EnableResourceControl()

	configs := []struct {
		name string
		json string
	}{
		{name: "free", json: `{"ltb-token-rpc-max-delay":"2ms","token-rpc-params":{"wait-retry-interval":"2ms","wait-retry-times":1},"request-unit":{"read-cost-per-byte":0}}`},
		{name: "zeroCPU", json: `{"ltb-token-rpc-max-delay":"2ms","token-rpc-params":{"wait-retry-interval":"2ms","wait-retry-times":1},"request-unit":{"read-cost-per-byte":1,"read-cpu-ms-cost":0}}`},
	}
	modes := []string{"success", "shrink", "expand", "expandShort", "preCancel", "preDeadline", "expectedPrevCommitTS"}

	for _, cfgCase := range configs {
		for _, mode := range modes {
			t.Run(cfgCase.name+"-"+mode, func(t *testing.T) {
				p := [2]int{1, 1}
				limit := uint64(7)
				switch mode {
				case "shrink":
					p = [2]int{3, 1}
				case "expand":
					p = [2]int{1, 3}
				case "expandShort":
					p = [2]int{1, 3}
					limit = 3
				case "expectedPrevCommitTS":
					limit = 2
				}

				mock, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
				require.NoError(t, err)
				defer mock.Close()
				id, _, region := testutils.BootstrapWithSingleStore(cluster)
				var peers []uint64
				add := func() {
					storeID := cluster.AllocID()
					peerID := cluster.AllocID()
					cluster.AddStore(storeID, fmt.Sprintf("store%d", storeID))
					cluster.AddPeer(region, storeID, peerID)
					peers = append(peers, peerID)
				}
				for i := 1; i < p[0]; i++ {
					add()
				}
				ls := &hookAwareDirectStore{reviewChargeStore: reviewChargeStore{storeID: id}}
				rpc := client.NewRPCClient(client.WithLocalStore(ls))
				defer rpc.Close()
				store, err := tikv.NewTestTiKVStore(rpc, pdClient, nil, nil, 0)
				require.NoError(t, err)
				defer store.Close()
				store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpc)))

				rd := util.NewRUDetails()
				baseCtx := context.WithValue(context.Background(), util.RUDetailsCtxKey, rd)
				bo := retry.NewBackofferWithVars(baseCtx, 5000, nil)
				loc, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
				require.NoError(t, err)
				_, err = store.GetRegionCache().GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
				require.NoError(t, err)
				require.True(t, store.IsKeyCachedLocalLeaderForWrite([]byte("a")))

				for i := p[0]; i < p[1]; i++ {
					add()
				}
				for i := p[0]; i > p[1]; i-- {
					cluster.RemovePeer(region, peers[i-2])
				}
				if p[0] != p[1] {
					store.GetRegionCache().InvalidateCachedRegion(loc.Region)
				}

				ctrl, err := rc.NewResourceGroupController(baseCtx, 1, auditTxnJSONProvider{
					auditVariableTxnCapProvider: auditVariableTxnCapProvider{limit: limit},
					jsonCfg:                     cfgCase.json,
				}, nil, 0)
				require.NoError(t, err)
				tikv.SetResourceControlInterceptor(ctrl)

				tx, err := store.Begin()
				require.NoError(t, err)
				tx.SetEnable1PC(true)
				tx.SetEnableAsyncCommit(true)
				tx.SetResourceGroupName("review")
				if mode == "expectedPrevCommitTS" {
					tx.SetExpectedPrevCommitTS([]byte("a"), 55)
				}
				require.NoError(t, tx.Set([]byte("a"), []byte("x")))

				commitCtx := baseCtx
				switch mode {
				case "preCancel":
					cctx, cancel := context.WithCancel(baseCtx)
					cancel()
					commitCtx = cctx
				case "preDeadline":
					dctx, cancel := context.WithDeadline(baseCtx, time.Now().Add(-time.Millisecond))
					defer cancel()
					commitCtx = dctx
				}

				err = tx.Commit(commitCtx)
				require.Equal(t, 0, ls.direct, "un-refundable RC config must decline precharged direct prewrite")

				if mode == "expectedPrevCommitTS" {
					var conflictErr *tikverr.ErrWriteConflict
					require.ErrorAs(t, err, &conflictErr, "declining ExpectedPrevCommitTS direct 1PC must fail closed with ErrWriteConflict")
					require.Equal(t, 0, ls.pb, "ExpectedPrevCommitTS must never send unchecked protobuf prewrite")
					require.InDelta(t, 0.0, rd.WRU(), 1e-12, "0 tokens must be precharged or leaked before retry")

					// Automatic optimistic retry (without ExpectedPrevCommitTS) under tight limit=2
					// must succeed cleanly via standard protobuf prewrite without throttling.
					retryTx, retryBeginErr := store.Begin()
					require.NoError(t, retryBeginErr)
					retryTx.SetEnable1PC(true)
					retryTx.SetEnableAsyncCommit(true)
					retryTx.SetResourceGroupName("review")
					require.NoError(t, retryTx.Set([]byte("a"), []byte("x")))
					require.NoError(t, retryTx.Commit(baseCtx))
					require.Equal(t, 0, ls.direct)
					require.Equal(t, 1, ls.pb)
					calc := rc.KVCalculator{RUConfig: ctrl.GetConfig()}
					var wantRetry rmpb.Consumption
					calc.BeforeKVRequest(&wantRetry, resourcecontrol.NewRequestInfo(3, id, 1, false))
					require.InDelta(t, wantRetry.WRU, rd.WRU(), 1e-12)
					return
				}

				aborted := mode == "expandShort" || mode == "preCancel" || mode == "preDeadline"
				calc := rc.KVCalculator{RUConfig: ctrl.GetConfig()}
				var want rmpb.Consumption
				if !aborted {
					require.NoError(t, err)
					require.Equal(t, 1, ls.pb)
					calc.BeforeKVRequest(&want, resourcecontrol.NewRequestInfo(3, id, int64(p[1]), false))
				} else {
					require.Error(t, err)
					require.Equal(t, 0, ls.pb)
				}
				require.InDelta(t, want.WRU, rd.WRU(), 1e-12)

				// Verify exact remaining limiter balance and zero read penalty on Store id.
				nextReplicas := int64(2)
				if mode == "expandShort" {
					nextReplicas = 1
				}
				nextReq := resourcecontrol.NewRequestInfo(3, id, nextReplicas, false)
				var nextCost rmpb.Consumption
				calc.BeforeKVRequest(&nextCost, nextReq)
				probeCtx, probeCancel := context.WithTimeout(baseCtx, 25*time.Millisecond)
				defer probeCancel()
				_, pen, _, _, probeErr := ctrl.OnRequestWait(probeCtx, "review", nextReq)
				require.Equal(t, want.WRU+nextCost.WRU <= float64(limit), probeErr == nil)
				if probeErr == nil && pen != nil {
					require.Zero(t, pen.GetKvReadRpcCount())
					require.Zero(t, pen.GetRRU())
				}
			})
		}
	}
}
