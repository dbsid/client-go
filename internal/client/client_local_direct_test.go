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
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikvrpc"
	resourceControlClient "github.com/tikv/pd/client/resource_group/controller"
)

type stubLocalStore struct {
	id uint64
}

func (s *stubLocalStore) IsLocal(_ string, storeID uint64) bool { return storeID == s.id }
func (s *stubLocalStore) Call(_ context.Context, _ []byte, _ *tikvpb.BatchCommandsResponse_Response, _ time.Duration) error {
	return ErrLocalStoreUnavailable
}

type captureReqClient struct {
	emptyClient
	lastReq *tikvrpc.Request
}

func (c *captureReqClient) SendRequest(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
	c.lastReq = req
	return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{}}, nil
}

type penaltyRecordingInterceptor struct {
	recordingInterceptor
	penalty      *rmpb.Consumption
	priority     uint32
	lastReqInfo  resourceControlClient.RequestInfo
	lastRespInfo resourceControlClient.ResponseInfo
}

func (p *penaltyRecordingInterceptor) OnRequestWait(
	_ context.Context, _ string, reqInfo resourceControlClient.RequestInfo,
) (*rmpb.Consumption, *rmpb.Consumption, time.Duration, uint32, error) {
	p.waitCalls++
	p.lastReqInfo = reqInfo
	return recordingRequestConsumption, p.penalty, 0, p.priority, nil
}

func (p *penaltyRecordingInterceptor) OnResponseWait(
	_ context.Context, _ string, _ resourceControlClient.RequestInfo, respInfo resourceControlClient.ResponseInfo,
) (*rmpb.Consumption, time.Duration, error) {
	p.respCalls++
	p.lastRespInfo = respInfo
	return &rmpb.Consumption{}, 0, nil
}

func TestResolveDirectLocalStoreHonorsOverrides(t *testing.T) {
	defStore := &stubLocalStore{id: 1}
	customStore := &stubLocalStore{id: 2}
	SetDefaultLocalStore(defStore)
	t.Cleanup(func() { SetDefaultLocalStore(nil) })

	// Default RPCClient (and interceptedClient / reqCollapse wrapping it) resolves defaultLocalStore.
	defaultRPC := NewRPCClient()
	t.Cleanup(func() { _ = defaultRPC.Close() })
	require.Same(t, defStore, ResolveDirectLocalStore(defaultRPC))
	require.Same(t, defStore, ResolveDirectLocalStore(NewInterceptedClient(defaultRPC)))
	require.Same(t, defStore, ResolveDirectLocalStore(NewReqCollapse(NewInterceptedClient(defaultRPC))))

	// WithLocalStore(nil) explicitly disables local routing even when default is set.
	disabledRPC := NewRPCClient(WithLocalStore(nil))
	t.Cleanup(func() { _ = disabledRPC.Close() })
	require.Nil(t, ResolveDirectLocalStore(disabledRPC))
	require.Nil(t, ResolveDirectLocalStore(NewInterceptedClient(disabledRPC)))
	require.Nil(t, ResolveDirectLocalStore(NewReqCollapse(NewInterceptedClient(disabledRPC))))

	// WithLocalStore(custom) overrides defaultLocalStore.
	overrideRPC := NewRPCClient(WithLocalStore(customStore))
	t.Cleanup(func() { _ = overrideRPC.Close() })
	require.Same(t, customStore, ResolveDirectLocalStore(overrideRPC))
	require.Same(t, customStore, ResolveDirectLocalStore(NewInterceptedClient(overrideRPC)))
	require.Same(t, customStore, ResolveDirectLocalStore(NewReqCollapse(NewInterceptedClient(overrideRPC))))

	// Arbitrary custom/mock Client implementations return nil.
	require.Nil(t, ResolveDirectLocalStore(emptyClient{}))
	require.Nil(t, ResolveDirectLocalStore(NewInterceptedClient(emptyClient{})))
	require.Nil(t, ResolveDirectLocalStore(NewReqCollapse(NewInterceptedClient(emptyClient{}))))

	// Closed RPCClient must return nil so direct local paths never bypass Close().
	closingRPC := NewRPCClient(WithLocalStore(customStore))
	require.Same(t, customStore, ResolveDirectLocalStore(closingRPC))
	require.NoError(t, closingRPC.Close())
	require.Nil(t, ResolveDirectLocalStore(closingRPC))
	require.Nil(t, ResolveDirectLocalStore(NewInterceptedClient(closingRPC)))
	// Even with timeout <= 0, closed RPCClient reports closed rather than DeadlineExceeded (R-16).
	_, closeErr := closingRPC.SendRequest(context.Background(), "127.0.0.1:20160", tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{}), 0)
	require.ErrorContains(t, closeErr, "rpcClient is closed")
}

func TestLocalPreSubmitErrorWrapUnwrap(t *testing.T) {
	wrapped := WrapLocalPreSubmitError(context.DeadlineExceeded)
	require.ErrorIs(t, wrapped, context.DeadlineExceeded)
	unwrapped, ok := UnwrapLocalPreSubmitError(wrapped)
	require.True(t, ok)
	require.Equal(t, context.DeadlineExceeded, unwrapped)

	_, ok = UnwrapLocalPreSubmitError(context.DeadlineExceeded)
	require.False(t, ok)
	require.Nil(t, WrapLocalPreSubmitError(nil))
}

func TestSkipOnceRequestWaitRCPreservesPenaltyAndPriority(t *testing.T) {
	expectedPenalty := &rmpb.Consumption{TotalCpuTimeMs: 12.5, WriteBytes: 4096}
	rec := &penaltyRecordingInterceptor{
		penalty:  expectedPenalty,
		priority: 12,
	}
	var iface resourceControlClient.ResourceGroupKVInterceptor = rec
	ResourceControlSwitch.Store(true)
	ResourceControlInterceptor.Store(&iface)
	t.Cleanup(func() {
		ResourceControlSwitch.Store(false)
		ResourceControlInterceptor.Store(nil)
	})

	req := &LocalDirectGetReq{
		PeerStoreID:       1,
		ResourceGroupName: "default",
		Key:               []byte("k1"),
	}
	var rcState LocalDirectGetRCState
	require.NoError(t, BeginLocalDirectGetRC(context.Background(), req, kv.AccessUnknown, &rcState))
	require.Equal(t, 1, rec.waitCalls)
	require.True(t, rcState.Active())

	fb := rcState.FallbackRC()
	require.True(t, fb.Active)
	require.Same(t, expectedPenalty, fb.Penalty)
	require.Equal(t, uint64(12), fb.Priority)

	capCli := &captureReqClient{}
	cli := NewInterceptedClient(capCli)
	ctx := WithSkipOnceRequestWaitRC(context.Background(), fb)

	// First fallback call skips OnRequestWait, applies pre-charged penalty & priority, and settles OnResponseWait.
	rpcReq1 := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("k1")})
	rpcReq1.Context.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "default"}
	_, err := cli.SendRequest(ctx, "127.0.0.1:20160", rpcReq1, time.Second)
	require.NoError(t, err)
	require.Equal(t, 1, rec.waitCalls)
	require.Equal(t, 1, rec.respCalls)
	require.Same(t, expectedPenalty, capCli.lastReq.GetResourceControlContext().Penalty)
	require.Equal(t, uint64(12), capCli.lastReq.GetResourceControlContext().OverridePriority)

	// Second call with the same ctx must run OnRequestWait normally (skip-once consumed).
	rpcReq2 := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("k1")})
	rpcReq2.Context.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "default"}
	_, err = cli.SendRequest(ctx, "127.0.0.1:20160", rpcReq2, time.Second)
	require.NoError(t, err)
	require.Equal(t, 2, rec.waitCalls)
	require.Equal(t, 2, rec.respCalls)

	// EndLocalDirectPrewriteRC must pass 0 ReadBytes / 0 KVCPU (matching MakeResponseInfo for Prewrite).
	pReq := &LocalDirectPrewriteReq{
		PeerStoreID:       1,
		ResourceGroupName: "default",
	}
	var pState LocalDirectGetRCState
	require.NoError(t, BeginLocalDirectPrewriteRC(context.Background(), pReq, 100, 3, 128, kv.AccessUnknown, &pState))
	pResp := &LocalDirectPrewriteResp{
		OnePcCommitTS:         99,
		ProcessedVersionsSize: 8192,
		ProcessWallTimeNs:     500000,
	}
	require.NoError(t, EndLocalDirectPrewriteRC(context.Background(), &pState, pResp))
	require.NotNil(t, rec.lastRespInfo)
	require.Equal(t, uint64(0), rec.lastRespInfo.ReadBytes())
	require.Equal(t, time.Duration(0), rec.lastRespInfo.KVCPU())
}

func TestSkipOnceRequestWaitRCMultiKeySplit(t *testing.T) {
	oldSwitch := ResourceControlSwitch.Load()
	oldInterceptor := ResourceControlInterceptor.Load()
	ResourceControlSwitch.Store(true)
	rec := &penaltyRecordingInterceptor{
		penalty:  &rmpb.Consumption{WriteBytes: 128},
		priority: 11,
	}
	var rcIface resourceControlClient.ResourceGroupKVInterceptor = rec
	ResourceControlInterceptor.Store(&rcIface)
	t.Cleanup(func() {
		ResourceControlSwitch.Store(oldSwitch)
		ResourceControlInterceptor.Store(oldInterceptor)
	})

	ic := NewInterceptedClient(&captureReqClient{})
	// Simulate a 3-key direct 1PC Prewrite fallback across a concurrent region split
	// into a 1-key shard and a 2-key shard: shard 1 consumes the precharged base RPC
	// without re-running OnRequestWait, shard 2 runs OnRequestWait with 0 write bytes
	// so PD charges the second physical RPC's base WRU without double-charging write
	// bytes, and a subsequent retry charges full write bytes normally.
	prechargedPenalty := rec.penalty
	rec.penalty = nil
	ctx := WithSkipOnceRequestWaitRC(context.Background(), LocalDirectFallbackRC{
		Active:         true,
		Penalty:        prechargedPenalty,
		Priority:       uint64(rec.priority),
		PreChargedKeys: 3,
	})
	mkPrewrite := func(startKey, endKey int) *tikvrpc.Request {
		muts := make([]*kvrpcpb.Mutation, 0, endKey-startKey)
		for i := startKey; i < endKey; i++ {
			muts = append(muts, &kvrpcpb.Mutation{Key: []byte{byte(i)}})
		}
		req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{StartVersion: 77, Mutations: muts})
		req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "default"}
		return req
	}

	req1 := mkPrewrite(0, 1)
	_, err := ic.SendRequest(ctx, "127.0.0.1:20160", req1, time.Second)
	require.NoError(t, err)
	require.Equal(t, 0, rec.waitCalls)
	require.EqualValues(t, 11, req1.GetResourceControlContext().OverridePriority)
	require.Equal(t, prechargedPenalty, req1.GetResourceControlContext().Penalty)

	req2 := mkPrewrite(1, 3)
	_, err = ic.SendRequest(ctx, "127.0.0.1:20160", req2, time.Second)
	require.NoError(t, err)
	require.Equal(t, 1, rec.waitCalls)
	require.Equal(t, uint64(0), rec.lastReqInfo.WriteBytes())
	require.EqualValues(t, 11, req2.GetResourceControlContext().OverridePriority)
	require.Nil(t, req2.GetResourceControlContext().Penalty)

	// Retry of already-seen shard [0, 1) must call OnRequestWait with full write bytes.
	reqRetry := mkPrewrite(0, 1)
	_, err = ic.SendRequest(ctx, "127.0.0.1:20160", reqRetry, time.Second)
	require.NoError(t, err)
	require.Equal(t, 2, rec.waitCalls)
	require.Equal(t, uint64(1), rec.lastReqInfo.WriteBytes())
}
