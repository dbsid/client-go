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
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/testutils"
)

type directHealthFeedbackStore struct {
	storeID        uint64
	localAddr      string
	directGetCalls atomic.Int32
	directPwCalls  atomic.Int32
	pbCalls        atomic.Int32
	feedbackCalls  atomic.Int32
	interval       time.Duration
}

func (s *directHealthFeedbackStore) IsLocal(addr string, id uint64) bool {
	return addr == s.localAddr || (id != 0 && id == s.storeID)
}

func (s *directHealthFeedbackStore) Call(context.Context, []byte, *tikvpb.BatchCommandsResponse_Response, time.Duration) error {
	s.pbCalls.Add(1)
	return nil
}

func (s *directHealthFeedbackStore) CallGetDirectSync(_ context.Context, req *client.LocalDirectGetReq, resp *client.LocalDirectGetResp) (bool, error) {
	s.directGetCalls.Add(1)
	resp.Value = append([]byte("direct:"), req.Key...)
	resp.CommitTS = 10
	return true, nil
}

func (s *directHealthFeedbackStore) CallPrewriteDirectSync(_ context.Context, req *client.LocalDirectPrewriteReq, resp *client.LocalDirectPrewriteResp) (bool, error) {
	s.directPwCalls.Add(1)
	resp.OnePcCommitTS = req.MinCommitTS
	return true, nil
}

func (s *directHealthFeedbackStore) HealthFeedback() (*kvrpcpb.HealthFeedback, time.Duration, error) {
	n := s.feedbackCalls.Add(1)
	return &kvrpcpb.HealthFeedback{
		StoreId:       s.storeID,
		FeedbackSeqNo: uint64(n),
		SlowScore:     42,
	}, s.interval, nil
}

type directFeedbackListener struct {
	mu  sync.Mutex
	got []*kvrpcpb.HealthFeedback
}

func (l *directFeedbackListener) OnHealthFeedback(fb *kvrpcpb.HealthFeedback) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.got = append(l.got, fb)
}

func TestReviewDirectLocalGetAndPrewriteSampleHealthFeedback(t *testing.T) {
	mockCli, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mockCli.Close() })

	localAddr := "store1"
	storeID := cluster.AllocID()
	peerID := cluster.AllocID()
	cluster.AddStore(storeID, localAddr)
	cluster.Bootstrap(cluster.AllocID(), []uint64{storeID}, []uint64{peerID}, peerID)

	ls := &directHealthFeedbackStore{
		storeID:   storeID,
		localAddr: localAddr,
		interval:  40 * time.Millisecond,
	}
	rpcCli := client.NewRPCClient(client.WithLocalStore(ls))
	t.Cleanup(func() { _ = rpcCli.Close() })

	store, err := NewTestTiKVStore(rpcCli, pdClient, nil, nil, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpcCli)))

	listener := &directFeedbackListener{}
	rpcCli.SetEventListener(listener)

	// Warm RegionCache so direct local Get and direct 1PC Prewrite take the zero-protobuf path.
	bo := retry.NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := store.GetRegionCache().LocateKey(bo, []byte("k1"))
	require.NoError(t, err)
	_, err = store.GetRegionCache().GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
	require.NoError(t, err)
	require.True(t, store.IsKeyCachedLocalLeaderForWrite([]byte("k1")))

	// 1. Multiple direct Gets within one interval sample HealthFeedback exactly once.
	for range 5 {
		entry, gErr := store.GetSnapshot(math.MaxUint64).Get(context.Background(), []byte("k1"))
		require.NoError(t, gErr)
		require.Equal(t, []byte("direct:k1"), entry.Value)
	}
	require.Equal(t, int32(5), ls.directGetCalls.Load())
	require.Zero(t, ls.pbCalls.Load())
	require.Equal(t, int32(1), ls.feedbackCalls.Load())

	// 2. After interval elapses, direct 1PC Prewrite samples HealthFeedback once more.
	time.Sleep(50 * time.Millisecond)
	for range 3 {
		txn, bErr := store.Begin()
		require.NoError(t, bErr)
		txn.SetEnable1PC(true)
		require.NoError(t, txn.Set([]byte("k1"), []byte("v1")))
		require.NoError(t, txn.Commit(context.Background()))
	}
	require.Equal(t, int32(3), ls.directPwCalls.Load())
	require.Zero(t, ls.pbCalls.Load())
	require.Equal(t, int32(2), ls.feedbackCalls.Load())

	listener.mu.Lock()
	defer listener.mu.Unlock()
	require.Len(t, listener.got, 2)
	require.Equal(t, uint64(2), listener.got[1].GetFeedbackSeqNo())
	require.Equal(t, int32(42), listener.got[1].GetSlowScore())
}

// foreignWrapperClient has the shape of TiDB's trace-injecting client: it
// forwards DirectLocalStore and the Client interface, nothing else.
type foreignWrapperClient struct{ Client }

func (c *foreignWrapperClient) DirectLocalStore() LocalStore {
	if p, ok := c.Client.(interface{ DirectLocalStore() LocalStore }); ok {
		return p.DirectLocalStore()
	}
	return nil
}

// Direct Get and direct 1PC successes sample local health feedback even when
// the RPCClient is wrapped by a client that does not forward sampling.
func TestDirectHealthFeedbackSampledThroughForeignClientWrapper(t *testing.T) {
	mock, cluster, pd, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	defer mock.Close()
	id, _, _ := testutils.BootstrapWithMultiRegions(cluster)
	ls := &directHealthFeedbackStore{storeID: id, localAddr: "store1", interval: time.Millisecond}
	rpc := client.NewRPCClient(client.WithLocalStore(ls))
	wrapped := &foreignWrapperClient{Client: rpc}
	store, err := NewTestTiKVStore(wrapped, pd, nil, nil, 0)
	require.NoError(t, err)
	defer store.Close()
	store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(wrapped)))
	rpc.SetEventListener(&directFeedbackListener{})
	bo := retry.NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := store.GetRegionCache().LocateKey(bo, []byte("k1"))
	require.NoError(t, err)
	_, err = store.GetRegionCache().GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
	require.NoError(t, err)
	require.True(t, store.IsKeyCachedLocalLeaderForWrite([]byte("k1")))
	_, err = store.GetSnapshot(math.MaxUint64).Get(context.Background(), []byte("k1"))
	require.NoError(t, err)
	require.Equal(t, int32(1), ls.feedbackCalls.Load(), "direct Get did not sample")
	time.Sleep(5 * time.Millisecond)
	txn, err := store.Begin()
	require.NoError(t, err)
	txn.SetEnable1PC(true)
	require.NoError(t, txn.Set([]byte("k1"), []byte("v1")))
	require.NoError(t, txn.Commit(context.Background()))
	require.Equal(t, int32(1), ls.directGetCalls.Load())
	require.Equal(t, int32(1), ls.directPwCalls.Load())
	require.Equal(t, int32(2), ls.feedbackCalls.Load(), "direct 1PC did not sample")
}
