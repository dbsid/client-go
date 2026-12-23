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

package transaction

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config/retry"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/internal/locate"
	"github.com/tikv/client-go/v2/internal/mockstore/mocktikv"
	"github.com/tikv/client-go/v2/internal/unionstore"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/util"
)

type prewriteCancelledDirectStore struct {
	storeID uint64
	fn      func() (bool, error)
}

func (s *prewriteCancelledDirectStore) IsLocal(_ string, id uint64) bool { return id == s.storeID }
func (s *prewriteCancelledDirectStore) Call(context.Context, []byte, *tikvpb.BatchCommandsResponse_Response, time.Duration) error {
	panic("unexpected fallback to generic LocalStore.Call")
}
func (s *prewriteCancelledDirectStore) CallPrewriteDirectSync(context.Context, *client.LocalDirectPrewriteReq, *client.LocalDirectPrewriteResp) (bool, error) {
	return s.fn()
}

type directContractKVStore struct {
	*stubKVStore
	cli client.Client
}

func (s *directContractKVStore) GetTiKVClient() client.Client { return s.cli }

func TestReviewOnePCDirectPostSubmitErrorIgnoresPrewriteCancelledFlag(t *testing.T) {
	cluster := mocktikv.NewCluster(mocktikv.MustNewMVCCStore())
	storeID, _, _ := mocktikv.BootstrapWithSingleStore(cluster)
	pdCli := mocktikv.NewPDClient(cluster)
	regionCache := locate.NewRegionCache(pdCli)
	t.Cleanup(regionCache.Close)

	bo := retry.NewBackofferWithVars(context.Background(), 5000, nil)
	loc, err := regionCache.LocateKey(bo, []byte("k1"))
	require.NoError(t, err)
	_, err = regionCache.GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
	require.NoError(t, err)

	postSubmitBoom := errors.New("lost callback after raft proposal")
	var committer *twoPhaseCommitter
	ls := &prewriteCancelledDirectStore{
		storeID: storeID,
		fn: func() (bool, error) {
			// Even if prewriteCancelled is set while a 1PC proposal is in flight,
			// single-phase 1PC commits cannot be un-proposed by a 2PC flag.
			atomic.StoreUint32(&committer.prewriteCancelled, 1)
			return true, postSubmitBoom
		},
	}
	rpc := client.NewRPCClient(client.WithLocalStore(ls))
	t.Cleanup(func() { _ = rpc.Close() })

	kvs := &directContractKVStore{
		stubKVStore: &stubKVStore{regionCache: regionCache},
		cli:         rpc,
	}
	memDB := unionstore.NewMemDB()
	require.NoError(t, memDB.Set([]byte("k1"), []byte("v1")))
	txn := &KVTxn{
		store:         kvs,
		startTS:       100,
		valid:         true,
		enable1PC:     true,
		vars:          kv.DefaultVars,
		RequestSource: &util.RequestSource{},
		us:            unionstore.NewUnionStore(memDB, nil),
	}
	committer, err = newTwoPhaseCommitter(txn, 1)
	require.NoError(t, err)
	require.NoError(t, committer.initKeysAndMutations(context.Background()))
	committer.setOnePC(true)

	handled, _, directErr := committer.tryLocalOnePCPrewriteDirect(context.Background(), bo)
	require.True(t, handled)
	require.True(t, tikverr.IsErrorUndetermined(directErr))
	require.ErrorIs(t, committer.getUndeterminedErr(), postSubmitBoom)
}
