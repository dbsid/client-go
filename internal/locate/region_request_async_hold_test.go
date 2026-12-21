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

package locate

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/internal/apicodec"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/internal/mockstore/mocktikv"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util/async"
)

type blockedLocalBatchGet struct {
	client.LocalStore
	client.LocalFastSyncStore
	entered, release chan struct{}
}

func (s *blockedLocalBatchGet) IsLocal(string, uint64) bool { return true }

func (s *blockedLocalBatchGet) CallBatchGetSync(context.Context, *kvrpcpb.Context, *kvrpcpb.BatchGetRequest) (*kvrpcpb.BatchGetResponse, bool, error) {
	close(s.entered)
	<-s.release
	return &kvrpcpb.BatchGetResponse{}, true, nil
}

type pausedRetryPool struct{ later chan func() }

func (p *pausedRetryPool) Go(f func()) { p.later <- f }

// An async attempt that times out while its local call still runs keeps its
// Store token until the call ends, so StoreLimit bounds real in-flight work.
func TestAsyncAttemptTimeoutKeepsStoreTokenWhileLocalCallRuns(t *testing.T) {
	defer kv.StoreLimit.Store(kv.StoreLimit.Load())
	kv.StoreLimit.Store(1)
	db := mocktikv.MustNewMVCCStore()
	defer db.Close()
	cluster := mocktikv.NewCluster(db)
	id, _, regionID := mocktikv.BootstrapWithSingleStore(cluster)
	pd := &CodecPDClient{mocktikv.NewPDClient(cluster), apicodec.NewCodecV1(apicodec.ModeTxn)}
	cache := NewRegionCache(pd)
	defer cache.Close()
	bo := retry.NewNoopBackoff(context.Background())
	loc, err := cache.LocateRegionByID(bo, regionID)
	require.NoError(t, err)
	store := cache.stores.getOrInsertDefault(id)
	ls := &blockedLocalBatchGet{entered: make(chan struct{}), release: make(chan struct{})}
	rpc := client.NewRPCClient(client.WithLocalStore(ls))
	defer rpc.Close()
	release := sync.OnceFunc(func() { close(ls.release) })
	defer release()
	sender := NewRegionRequestSender(cache, rpc, oracle.NoopReadTSValidator{})
	req := tikvrpc.NewRequest(tikvrpc.CmdBatchGet, &kvrpcpb.BatchGetRequest{Keys: [][]byte{[]byte("a")}, Version: 42})
	rl := async.NewRunLoop()
	pool := &pausedRetryPool{later: make(chan func(), 1)}
	rl.Pool = pool // hold the retry at submission so it takes no token
	sender.SendReqAsync(bo, req, loc.Region, 100*time.Millisecond, async.NewCallback(rl, func(*tikvrpc.ResponseExt, error) {}))
	select {
	case <-ls.entered:
	case <-time.After(time.Second):
		t.Fatal("local worker never entered")
	}
	require.Equal(t, int64(1), store.tokenCount.Load())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err = rl.Exec(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), store.tokenCount.Load(), "token released while the local call still runs")
	release()
	require.Eventually(t, func() bool { return store.tokenCount.Load() == 0 }, time.Second, time.Millisecond)
}
