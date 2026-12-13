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

package tikv

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/testutils"
)

type stubDirectPrewriteLocalStore struct {
	localAddr string
}

func (s *stubDirectPrewriteLocalStore) IsLocal(addr string, _ uint64) bool { return addr == s.localAddr }
func (s *stubDirectPrewriteLocalStore) Call(context.Context, []byte, *tikvpb.BatchCommandsResponse_Response, time.Duration) error {
	return nil
}
func (s *stubDirectPrewriteLocalStore) CallPrewriteDirectSync(context.Context, *client.LocalDirectPrewriteReq, *client.LocalDirectPrewriteResp) (bool, error) {
	return false, nil
}

func TestKVStoreDirectLocalPrewriteHelpers(t *testing.T) {
	var nilStore *KVStore
	require.False(t, nilStore.HasDirectLocalPrewriteStore())
	require.False(t, nilStore.IsKeyCachedLocalLeaderForWrite([]byte("a")))

	mockCli, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mockCli.Close() })
	localAddr := "store1"
	remoteAddr := "store2"
	storeID1, storeID2 := cluster.AllocID(), cluster.AllocID()
	cluster.AddStore(storeID1, localAddr)
	cluster.AddStore(storeID2, remoteAddr)
	p1, p2 := cluster.AllocID(), cluster.AllocID()
	cluster.Bootstrap(cluster.AllocID(), []uint64{storeID1, storeID2}, []uint64{p1, p2}, p1)
	// Split at "m": [ "", "m" ) led by storeID1 (local), [ "m", "" ) led by storeID2 (remote).
	r1, _, _, _ := cluster.GetRegionByKey([]byte("a"))
	r2ID := cluster.AllocID()
	r2Peer1, r2Peer2 := cluster.AllocID(), cluster.AllocID()
	cluster.Split(r1.GetId(), r2ID, []byte("m"), []uint64{r2Peer1, r2Peer2}, r2Peer2)

	ls := &stubDirectPrewriteLocalStore{localAddr: localAddr}
	rpcCli := client.NewRPCClient(client.WithLocalStore(ls))
	store, err := NewTestTiKVStore(rpcCli, pdClient, nil, nil, 0)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = store.Close()
	})

	// NewTestTiKVStore wraps the client in CodecClient (unknown wrapper), so direct local store is not exposed.
	require.False(t, store.HasDirectLocalPrewriteStore())

	// Install the real NewKVStore client wrapper chain: reqCollapse -> interceptedClient -> RPCClient.
	store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpcCli)))

	// Before RegionCache is populated, local prewrite store exists but key is not cached yet.
	require.True(t, store.HasDirectLocalPrewriteStore())
	require.False(t, store.IsKeyCachedLocalLeaderForWrite([]byte("a")))

	// Populate RegionCache and resolve store addresses for both regions.
	bo := retry.NewBackofferWithVars(context.Background(), 5000, nil)
	locA, err := store.GetRegionCache().LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	_, err = store.GetRegionCache().GetTiKVRPCContext(bo, locA.Region, kv.ReplicaReadLeader, 0)
	require.NoError(t, err)
	locZ, err := store.GetRegionCache().LocateKey(bo, []byte("z"))
	require.NoError(t, err)
	_, err = store.GetRegionCache().GetTiKVRPCContext(bo, locZ.Region, kv.ReplicaReadLeader, 0)
	require.NoError(t, err)

	require.True(t, store.IsKeyCachedLocalLeaderForWrite([]byte("a")))
	require.False(t, store.IsKeyCachedLocalLeaderForWrite([]byte("z")))

	// Explicit WithLocalStore(nil) disables direct local prewrite even if default local store is registered.
	client.SetDefaultLocalStore(ls)
	t.Cleanup(func() { client.SetDefaultLocalStore(nil) })

	disabledCli := client.NewRPCClient(client.WithLocalStore(nil))
	disabledStore, err := NewTestTiKVStore(disabledCli, pdClient, nil, nil, 0)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = disabledStore.Close()
	})
	disabledStore.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(disabledCli)))
	require.False(t, disabledStore.HasDirectLocalPrewriteStore())
	require.False(t, disabledStore.IsKeyCachedLocalLeaderForWrite([]byte("a")))
	require.Nil(t, ResolveDirectLocalStore(disabledCli))
	require.Same(t, ls, ResolveDirectLocalStore(rpcCli))

	// Close stops resolving direct local store.
	require.NoError(t, rpcCli.Close())
	require.False(t, store.HasDirectLocalPrewriteStore())
	require.False(t, store.IsKeyCachedLocalLeaderForWrite([]byte("a")))
}

type stubDirectAndFastGetLocalStore struct {
	localAddr      string
	directGetCalls atomic.Int32
	fastGetCalls   atomic.Int32
	pbCalls        atomic.Int32
	directBlock    atomic.Bool
}

func (s *stubDirectAndFastGetLocalStore) IsLocal(addr string, _ uint64) bool {
	return addr == s.localAddr
}

func (s *stubDirectAndFastGetLocalStore) CallGetDirectSync(_ context.Context, req *client.LocalDirectGetReq, resp *client.LocalDirectGetResp) (bool, error) {
	s.directGetCalls.Add(1)
	if s.directBlock.Load() {
		return false, nil
	}
	resp.Value = append([]byte("direct:"), req.Key...)
	return true, nil
}

func (s *stubDirectAndFastGetLocalStore) CallGetSync(_ context.Context, _ *kvrpcpb.Context, req *kvrpcpb.GetRequest) (*kvrpcpb.GetResponse, bool, error) {
	s.fastGetCalls.Add(1)
	return &kvrpcpb.GetResponse{Value: append([]byte("fast:"), req.Key...)}, true, nil
}

func (s *stubDirectAndFastGetLocalStore) CallBatchGetSync(context.Context, *kvrpcpb.Context, *kvrpcpb.BatchGetRequest) (*kvrpcpb.BatchGetResponse, bool, error) {
	return nil, false, nil
}

func (s *stubDirectAndFastGetLocalStore) CallPessimisticLockSync(context.Context, *kvrpcpb.Context, *kvrpcpb.PessimisticLockRequest) (*kvrpcpb.PessimisticLockResponse, bool, error) {
	return nil, false, nil
}

func (s *stubDirectAndFastGetLocalStore) Call(_ context.Context, req []byte, resp *tikvpb.BatchCommandsResponse_Response, _ time.Duration) error {
	s.pbCalls.Add(1)
	decoded := &tikvpb.BatchCommandsRequest_Request{}
	if err := decoded.Unmarshal(req); err != nil {
		return err
	}
	if decoded.GetGet() != nil {
		resp.Cmd = &tikvpb.BatchCommandsResponse_Response_Get{
			Get: &kvrpcpb.GetResponse{
				RegionError: &errorpb.Error{
					ServerIsBusy: &errorpb.ServerIsBusy{BackoffMs: 1},
				},
			},
		}
	}
	return nil
}

func TestKVSnapshotDirectLocalGetSkipOnceFastFallback(t *testing.T) {
	mockCli, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mockCli.Close() })

	localAddr := "store1"
	storeID1 := cluster.AllocID()
	p1 := cluster.AllocID()
	cluster.AddStore(storeID1, localAddr)
	cluster.Bootstrap(cluster.AllocID(), []uint64{storeID1}, []uint64{p1}, p1)

	ls := &stubDirectAndFastGetLocalStore{localAddr: localAddr}
	rpcCli := client.NewRPCClient(client.WithLocalStore(ls))
	t.Cleanup(func() { _ = rpcCli.Close() })

	store, err := NewTestTiKVStore(rpcCli, pdClient, nil, nil, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpcCli)))

	// 1. Cold region cache: tryLocalGetDirectLocked misses pre-FFI (!cachedOK),
	// so Attempt 1 inside s.get MUST still take CallGetSync (zero pbCalls).
	snapCold := store.GetSnapshot(10)
	entry, err := snapCold.Get(context.Background(), []byte("k1"))
	require.NoError(t, err)
	require.Equal(t, []byte("fast:k1"), entry.Value)
	require.EqualValues(t, 0, ls.directGetCalls.Load())
	require.EqualValues(t, 1, ls.fastGetCalls.Load())
	require.EqualValues(t, 0, ls.pbCalls.Load())

	// 2. Warm region cache + direct FFI WOULD_BLOCK (!handled):
	// Attempt 1 inside s.get MUST skip CallGetSync once and call LocalStore.Call
	// directly to fetch RegionError(ServerIsBusy), back off synchronously, and
	// Attempt 2 MUST re-enable and hit CallGetSync!
	ls.directBlock.Store(true)
	snapBusy := store.GetSnapshot(20)
	entry, err = snapBusy.Get(context.Background(), []byte("k2"))
	require.NoError(t, err)
	require.Equal(t, []byte("fast:k2"), entry.Value)
	require.EqualValues(t, 1, ls.directGetCalls.Load())
	// fastGetCalls increased by ONLY 1 (Attempt 2 after backoff), NOT 2!
	require.EqualValues(t, 2, ls.fastGetCalls.Load())
	// pbCalls == 1: Attempt 1 CmdGet (returns ServerIsBusy).
	require.EqualValues(t, 1, ls.pbCalls.Load())
}
