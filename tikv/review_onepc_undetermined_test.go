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
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config/retry"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/testutils"
)

type contractDirectPrewriteStore struct {
	storeID       uint64
	directCalls   atomic.Int32
	pbCalls       atomic.Int32
	rollbackCalls atomic.Int32
	fn            func(ctx context.Context, req *client.LocalDirectPrewriteReq, resp *client.LocalDirectPrewriteResp) (bool, error)
}

func (s *contractDirectPrewriteStore) IsLocal(_ string, id uint64) bool {
	return id == s.storeID
}

func (s *contractDirectPrewriteStore) CallPrewriteDirectSync(
	ctx context.Context,
	req *client.LocalDirectPrewriteReq,
	resp *client.LocalDirectPrewriteResp,
) (bool, error) {
	s.directCalls.Add(1)
	return s.fn(ctx, req, resp)
}

func (s *contractDirectPrewriteStore) Call(_ context.Context, raw []byte, out *tikvpb.BatchCommandsResponse_Response, _ time.Duration) error {
	var req tikvpb.BatchCommandsRequest_Request
	if err := req.Unmarshal(raw); err != nil {
		return err
	}
	if req.GetBatchRollback() != nil || req.GetCleanup() != nil {
		s.rollbackCalls.Add(1)
		out.Cmd = &tikvpb.BatchCommandsResponse_Response_BatchRollback{
			BatchRollback: &kvrpcpb.BatchRollbackResponse{},
		}
		return nil
	}
	s.pbCalls.Add(1)
	if p := req.GetPrewrite(); p != nil {
		out.Cmd = &tikvpb.BatchCommandsResponse_Response_Prewrite{
			Prewrite: &kvrpcpb.PrewriteResponse{OnePcCommitTs: p.MinCommitTs},
		}
	}
	return nil
}

func TestReviewOnePCDirectResultContract(t *testing.T) {
	setupStore := func(t *testing.T, fn func(context.Context, *client.LocalDirectPrewriteReq, *client.LocalDirectPrewriteResp) (bool, error)) (*KVStore, *contractDirectPrewriteStore) {
		mockCli, cluster, pdClient, err := testutils.NewMockTiKV("", nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = mockCli.Close() })
		id, _, _ := testutils.BootstrapWithSingleStore(cluster)
		ls := &contractDirectPrewriteStore{storeID: id, fn: fn}
		rpc := client.NewRPCClient(client.WithLocalStore(ls))
		t.Cleanup(func() { _ = rpc.Close() })
		store, err := NewTestTiKVStore(rpc, pdClient, nil, nil, 0)
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.Close() })
		store.SetTiKVClient(client.NewReqCollapse(client.NewInterceptedClient(rpc)))

		bo := retry.NewBackofferWithVars(context.Background(), 5000, nil)
		loc, err := store.GetRegionCache().LocateKey(bo, []byte("k1"))
		require.NoError(t, err)
		_, err = store.GetRegionCache().GetTiKVRPCContext(bo, loc.Region, kv.ReplicaReadLeader, 0)
		require.NoError(t, err)
		require.True(t, store.IsKeyCachedLocalLeaderForWrite([]byte("k1")))
		return store, ls
	}

	t.Run("ConfirmedOnePCCommit", func(t *testing.T) {
		store, ls := setupStore(t, func(_ context.Context, req *client.LocalDirectPrewriteReq, resp *client.LocalDirectPrewriteResp) (bool, error) {
			resp.OnePcCommitTS = req.MinCommitTS
			return true, nil
		})
		txn, err := store.Begin()
		require.NoError(t, err)
		txn.SetEnable1PC(true)
		require.NoError(t, txn.Set([]byte("k1"), []byte("v1")))
		require.NoError(t, txn.Commit(context.Background()))
		require.Equal(t, int32(1), ls.directCalls.Load())
		require.Zero(t, ls.pbCalls.Load())
	})

	t.Run("ConfirmedWriteConflict", func(t *testing.T) {
		store, ls := setupStore(t, func(_ context.Context, req *client.LocalDirectPrewriteReq, resp *client.LocalDirectPrewriteResp) (bool, error) {
			resp.HasConflict = true
			resp.ConflictStartTS = req.StartVersion
			resp.ConflictTS = req.StartVersion + 5
			resp.ConflictKey = []byte("k1")
			return true, nil
		})
		txn, err := store.Begin()
		require.NoError(t, err)
		txn.SetEnable1PC(true)
		require.NoError(t, txn.Set([]byte("k1"), []byte("v1")))
		err = txn.Commit(context.Background())
		require.Error(t, err)
		require.False(t, tikverr.IsErrorUndetermined(err))
		var wc *tikverr.ErrWriteConflict
		require.ErrorAs(t, err, &wc)
		require.Equal(t, int32(1), ls.directCalls.Load())
		require.Zero(t, ls.pbCalls.Load())
	})

	t.Run("PreSubmitRejectionDoesNotMarkUndeterminedOrFallback", func(t *testing.T) {
		preSubmitBoom := errors.New("cluster id mismatch before proposal")
		store, ls := setupStore(t, func(context.Context, *client.LocalDirectPrewriteReq, *client.LocalDirectPrewriteResp) (bool, error) {
			return true, client.WrapLocalPreSubmitError(preSubmitBoom)
		})
		txn, err := store.Begin()
		require.NoError(t, err)
		txn.SetEnable1PC(true)
		require.NoError(t, txn.Set([]byte("k1"), []byte("v1")))
		err = txn.Commit(context.Background())
		require.ErrorIs(t, err, preSubmitBoom)
		require.False(t, tikverr.IsErrorUndetermined(err))
		require.Equal(t, int32(1), ls.directCalls.Load())
		require.Zero(t, ls.pbCalls.Load())
	})

	t.Run("PostSubmitErrorMarksUndeterminedWithoutFallback", func(t *testing.T) {
		store, ls := setupStore(t, func(context.Context, *client.LocalDirectPrewriteReq, *client.LocalDirectPrewriteResp) (bool, error) {
			return true, context.DeadlineExceeded
		})
		txn, err := store.Begin()
		require.NoError(t, err)
		txn.SetEnable1PC(true)
		require.NoError(t, txn.Set([]byte("k1"), []byte("v1")))
		err = txn.Commit(context.Background())
		require.True(t, tikverr.IsErrorUndetermined(err), "expected ErrResultUndetermined, got %v", err)
		require.Equal(t, int32(1), ls.directCalls.Load())
		require.Zero(t, ls.pbCalls.Load())
		require.Zero(t, ls.rollbackCalls.Load())
	})

	t.Run("UnhandledSyncErrorStillMarksUndeterminedWithout2PCReplay", func(t *testing.T) {
		store, ls := setupStore(t, func(context.Context, *client.LocalDirectPrewriteReq, *client.LocalDirectPrewriteResp) (bool, error) {
			// Simulates outer FFI unwind or unrecognized status code returning handled=false with non-pre-submit err.
			return false, errors.New("outer FFI panic / unknown status code")
		})
		txn, err := store.Begin()
		require.NoError(t, err)
		txn.SetEnable1PC(true)
		require.NoError(t, txn.Set([]byte("k1"), []byte("v1")))
		err = txn.Commit(context.Background())
		require.True(t, tikverr.IsErrorUndetermined(err), "expected ErrResultUndetermined, got %v", err)
		require.Equal(t, int32(1), ls.directCalls.Load())
		require.Zero(t, ls.pbCalls.Load(), "must NEVER fall back to 2PC when outcome is undetermined")
	})

	t.Run("HandledZeroOnePCCommitTSWithoutConflictMarksUndetermined", func(t *testing.T) {
		store, ls := setupStore(t, func(_ context.Context, _ *client.LocalDirectPrewriteReq, resp *client.LocalDirectPrewriteResp) (bool, error) {
			resp.HasConflict = false
			resp.OnePcCommitTS = 0
			return true, nil
		})
		txn, err := store.Begin()
		require.NoError(t, err)
		txn.SetEnable1PC(true)
		require.NoError(t, txn.Set([]byte("k1"), []byte("v1")))
		err = txn.Commit(context.Background())
		require.True(t, tikverr.IsErrorUndetermined(err), "zero OnePcCommitTS with handled=true must mark undetermined")
		require.Equal(t, int32(1), ls.directCalls.Load())
		require.Zero(t, ls.pbCalls.Load(), "must NEVER replay prewrite via 2PC after handled=true")
	})

	t.Run("HandledConflictWithNonZeroCommitTSMarksUndetermined", func(t *testing.T) {
		store, ls := setupStore(t, func(_ context.Context, req *client.LocalDirectPrewriteReq, resp *client.LocalDirectPrewriteResp) (bool, error) {
			resp.HasConflict = true
			resp.OnePcCommitTS = req.MinCommitTS
			return true, nil
		})
		txn, err := store.Begin()
		require.NoError(t, err)
		txn.SetEnable1PC(true)
		require.NoError(t, txn.Set([]byte("k1"), []byte("v1")))
		err = txn.Commit(context.Background())
		require.True(t, tikverr.IsErrorUndetermined(err))
		require.Zero(t, ls.pbCalls.Load())
	})

	t.Run("HandledCommitTSOutsideRequestBoundsMarksUndetermined", func(t *testing.T) {
		cases := []struct {
			name string
			pick func(*client.LocalDirectPrewriteReq) uint64
		}{
			{"AtStartVersion", func(r *client.LocalDirectPrewriteReq) uint64 { return r.StartVersion }},
			{"BelowMinCommitTS", func(r *client.LocalDirectPrewriteReq) uint64 { return r.MinCommitTS - 1 }},
			{"AboveMaxCommitTS", func(r *client.LocalDirectPrewriteReq) uint64 { return r.MaxCommitTS + 1 }},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var maxCommitTS atomic.Uint64
				store, ls := setupStore(t, func(_ context.Context, req *client.LocalDirectPrewriteReq, resp *client.LocalDirectPrewriteResp) (bool, error) {
					maxCommitTS.Store(req.MaxCommitTS)
					resp.OnePcCommitTS = tc.pick(req)
					return true, nil
				})
				txn, err := store.Begin()
				require.NoError(t, err)
				txn.SetEnable1PC(true)
				require.NoError(t, txn.Set([]byte("k1"), []byte("v1")))
				err = txn.Commit(context.Background())
				require.NotZero(t, maxCommitTS.Load(), "1PC must carry a MaxCommitTS")
				require.True(t, tikverr.IsErrorUndetermined(err), "got %v", err)
				require.Equal(t, int32(1), ls.directCalls.Load())
				require.Zero(t, ls.pbCalls.Load(), "must NEVER replay prewrite via 2PC after handled=true")
			})
		}
	})

	t.Run("LocalStoreUnavailableFallsBackOnlyWithoutExpectedPrevCommitTS", func(t *testing.T) {
		store, ls := setupStore(t, func(context.Context, *client.LocalDirectPrewriteReq, *client.LocalDirectPrewriteResp) (bool, error) {
			return true, client.ErrLocalStoreUnavailable
		})

		// Normal 1PC transaction falls back to protobuf prewrite cleanly.
		txn1, err := store.Begin()
		require.NoError(t, err)
		txn1.SetEnable1PC(true)
		require.NoError(t, txn1.Set([]byte("k1"), []byte("v1")))
		require.NoError(t, txn1.Commit(context.Background()))
		require.Equal(t, int32(1), ls.directCalls.Load())
		require.Equal(t, int32(1), ls.pbCalls.Load())

		// ExpectedPrevCommitTS transaction MUST fail closed with ErrWriteConflict instead of degrading!
		txn2, err := store.Begin()
		require.NoError(t, err)
		txn2.SetEnable1PC(true)
		txn2.SetExpectedPrevCommitTS([]byte("k1"), 77)
		require.NoError(t, txn2.Set([]byte("k1"), []byte("v2")))
		err = txn2.Commit(context.Background())
		require.Error(t, err)
		require.False(t, tikverr.IsErrorUndetermined(err))
		var wc *tikverr.ErrWriteConflict
		require.ErrorAs(t, err, &wc)
		require.Equal(t, int32(2), ls.directCalls.Load())
		require.Equal(t, int32(1), ls.pbCalls.Load(), "must not send unchecked protobuf prewrite")
	})
}
