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
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/meta_storagepb"
	"github.com/pingcap/kvproto/pkg/metapb"
	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/internal/resourcecontrol"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/opt"
	resourceControlClient "github.com/tikv/pd/client/resource_group/controller"
)

func TestReviewSplitAndRetry(t *testing.T) {
	ctx := WithSkipOnceRequestWaitRC(context.Background(), LocalDirectFallbackRC{Active: true, PreChargedKeys: 3})
	skip := func(keys string) bool {
		pw := &kvrpcpb.PrewriteRequest{StartVersion: 42}
		for _, k := range keys {
			pw.Mutations = append(pw.Mutations, &kvrpcpb.Mutation{Key: []byte(string(k))})
		}
		_, _, ok := consumeSkipOnceRequestWaitRC(ctx, tikvrpc.NewRequest(tikvrpc.CmdPrewrite, pw))
		return ok
	}
	got := [3]bool{skip("A"), skip("A"), skip("BC")}
	if got != [3]bool{true, false, true} {
		t.Errorf("skipped OnRequestWait for A, retry A, BC = %v", got)
	}
}

type concurrentPrewriteStubClient struct {
	emptyClient
}

func (concurrentPrewriteStubClient) SendRequest(_ context.Context, _ string, _ *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
	return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
}

type accountingProbeInterceptor struct {
	resourceControlClient.ResourceGroupKVInterceptor
	mu      sync.Mutex
	charged []uint64
	settled []uint64
	penalty *rmpb.Consumption
	prio    uint32
}

func (a *accountingProbeInterceptor) OnRequestWait(
	_ context.Context, _ string, req resourceControlClient.RequestInfo,
) (*rmpb.Consumption, *rmpb.Consumption, time.Duration, uint32, error) {
	a.mu.Lock()
	a.charged = append(a.charged, req.WriteBytes())
	a.mu.Unlock()
	return &rmpb.Consumption{}, a.penalty, 0, a.prio, nil
}

func (a *accountingProbeInterceptor) OnResponseWait(
	_ context.Context, _ string, req resourceControlClient.RequestInfo, _ resourceControlClient.ResponseInfo,
) (*rmpb.Consumption, time.Duration, error) {
	a.mu.Lock()
	a.settled = append(a.settled, req.WriteBytes())
	a.mu.Unlock()
	return &rmpb.Consumption{}, 0, nil
}

func (a *accountingProbeInterceptor) IsBackgroundRequest(context.Context, string, string) bool {
	return false
}

func TestReviewPrewriteRCMutationIdentityDeltaBypassAndPenaltyOnce(t *testing.T) {
	oldSwitch := ResourceControlSwitch.Load()
	oldInterceptor := ResourceControlInterceptor.Load()
	ResourceControlSwitch.Store(true)
	t.Cleanup(func() {
		ResourceControlSwitch.Store(oldSwitch)
		ResourceControlInterceptor.Store(oldInterceptor)
	})

	expectedPenalty := &rmpb.Consumption{WriteBytes: 64, TotalCpuTimeMs: 3.5}
	probe := &accountingProbeInterceptor{
		penalty: expectedPenalty,
		prio:    9,
	}
	var rcIface resourceControlClient.ResourceGroupKVInterceptor = probe
	ResourceControlInterceptor.Store(&rcIface)

	// Precharge 2 mutations ("a":"1", "b":"2") for txn startTS=100:
	// primary="a"(1) + "a":"1"(2) + "b":"2"(2) = 5 writeBytes.
	dReq := &LocalDirectPrewriteReq{
		PeerStoreID:       1,
		ResourceGroupName: "rg1",
		PrimaryLock:       []byte("a"),
		StartVersion:      100,
		MutationsLen:      2,
	}
	dReq.Mutations[0] = LocalDirectPrewriteMutation{Key: []byte("a"), Value: []byte("1")}
	dReq.Mutations[1] = LocalDirectPrewriteMutation{Key: []byte("b"), Value: []byte("2")}

	var rcState LocalDirectGetRCState
	require.NoError(t, BeginLocalDirectPrewriteRC(context.Background(), dReq, 5, 3, 40, kv.AccessLocalZone, &rcState))
	require.Equal(t, []uint64{5}, probe.charged)

	// Drop probe.penalty so subsequent OnRequestWait calls do not attach new penalties;
	// only the precharged penalty should appear once across fallback shards.
	probe.penalty = nil

	ctx := WithSkipOnceRequestWaitRC(context.Background(), rcState.FallbackRC())
	ic := NewInterceptedClient(concurrentPrewriteStubClient{})

	// 1. Auxiliary commands (CmdCheckTxnStatus, CmdGet) and bypass requests on the same
	// ctx MUST NOT consume the prewrite precharge!
	checkReq := tikvrpc.NewRequest(tikvrpc.CmdCheckTxnStatus, &kvrpcpb.CheckTxnStatusRequest{PrimaryKey: []byte("a"), LockTs: 100})
	checkReq.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "rg1"}
	_, err := ic.SendRequest(ctx, "127.0.0.1:1", checkReq, time.Second)
	require.NoError(t, err)

	bypassPw := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{
		StartVersion: 100,
		PrimaryLock:  []byte("a"),
		Mutations:    []*kvrpcpb.Mutation{{Key: []byte("a"), Value: []byte("1")}},
	})
	bypassPw.RequestSource = util.InternalRequestPrefix + util.InternalTxnOthers
	bypassPw.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "rg1"}
	_, err = ic.SendRequest(ctx, "127.0.0.1:1", bypassPw, time.Second)
	require.NoError(t, err)

	// Different transaction StartVersion (200 != 100) MUST NOT consume txn 100's precharge!
	otherTxnPw := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{
		StartVersion: 200,
		PrimaryLock:  []byte("a"),
		Mutations:    []*kvrpcpb.Mutation{{Key: []byte("a"), Value: []byte("1")}},
	})
	otherTxnPw.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "rg1"}
	_, err = ic.SendRequest(ctx, "127.0.0.1:1", otherTxnPw, time.Second)
	require.NoError(t, err)
	// CmdCheckTxnStatus charged 0 (writeBytes=0), otherTxnPw charged 3 -> txn 100's precharge is still intact!
	probe.mu.Lock()
	probe.charged = []uint64{5}
	probe.settled = nil
	probe.mu.Unlock()

	// 2. Concurrent split + mixed batch + retries on txn 100:
	// - Shard 1: primary "a":"1" (actual 1+2 = 3 == credit 3 -> full skip!)
	// - Shard 2 (mixed batch): precharged "b":"2" (credit 2) + new key "c":"33" (3) + primary "a" (1) = actual 6 -> delta 4!
	// - Concurrent retries of Shard 1 and Shard 2 -> must charge full 3 and 6!
	var penaltyCount atomic.Int32
	runShard := func(muts []*kvrpcpb.Mutation) error {
		req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{
			StartVersion: 100,
			PrimaryLock:  []byte("a"),
			Mutations:    muts,
		})
		req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "rg1"}
		// Same placement as the precharge: store 1, 3 replicas, local zone.
		req.Context.Peer = &metapb.Peer{StoreId: 1}
		req.ReplicaNumber = 3
		req.AccessLocation = kv.AccessLocalZone
		_, sErr := ic.SendRequest(ctx, "127.0.0.1:1", req, time.Second)
		if sErr != nil {
			return sErr
		}
		if req.GetResourceControlContext().Penalty != nil {
			penaltyCount.Add(1)
		}
		return nil
	}

	errs := make([]error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		errs[0] = runShard([]*kvrpcpb.Mutation{{Key: []byte("a"), Value: []byte("1")}})
	}()
	go func() {
		defer wg.Done()
		errs[1] = runShard([]*kvrpcpb.Mutation{
			{Key: []byte("b"), Value: []byte("2")},
			{Key: []byte("c"), Value: []byte("33")},
		})
	}()
	wg.Wait()
	for i, sErr := range errs {
		require.NoError(t, sErr, "shard %d", i)
	}

	require.Equal(t, int32(1), penaltyCount.Load(), "precharged penalty must be attached at most once")
	var sumCharged, sumSettled uint64
	for _, v := range probe.charged {
		sumCharged += v
	}
	for _, v := range probe.settled {
		sumSettled += v
	}
	// Precharge (5) + Shard 1 (0) + Shard 2 mixed delta (4) = 9 == Settled (3 + 6 = 9)!
	require.Equal(t, uint64(9), sumSettled)
	require.Equal(t, sumSettled, sumCharged, "cumulative precharged + delta bytes must equal settled bytes")

	// Subsequent retry of "a" must charge full 3 bytes (no double-skip).
	require.NoError(t, runShard([]*kvrpcpb.Mutation{{Key: []byte("a"), Value: []byte("1")}}))
	require.Equal(t, int32(1), penaltyCount.Load())
	require.Equal(t, uint64(3), probe.charged[len(probe.charged)-1])
}

type weightedProbeInterceptor struct {
	*accountingProbeInterceptor
	paid, settled uint64
}

func (w *weightedProbeInterceptor) OnRequestWait(
	ctx context.Context, group string, req resourceControlClient.RequestInfo,
) (*rmpb.Consumption, *rmpb.Consumption, time.Duration, uint32, error) {
	w.paid += req.WriteBytes() * uint64(req.ReplicaNumber())
	return w.accountingProbeInterceptor.OnRequestWait(ctx, group, req)
}

func (w *weightedProbeInterceptor) OnResponseWait(
	ctx context.Context, group string, req resourceControlClient.RequestInfo, resp resourceControlClient.ResponseInfo,
) (*rmpb.Consumption, time.Duration, error) {
	w.settled += req.WriteBytes() * uint64(req.ReplicaNumber())
	return w.accountingProbeInterceptor.OnResponseWait(ctx, group, req, resp)
}

// A direct 1PC already precharged on store 1 that falls back in a single
// physical RPC to store 2 never double-charges KvWriteRpcCount (1 physical RPC
// == 1 OnRequestWait), settles unpaid cross-AZ traffic through OnResponseWait,
// and never leaks store 1's penalty to store 2.
func TestPrewriteFallbackPlacementChangeSettlesWeightedBytes(t *testing.T) {
	defer ResourceControlSwitch.Store(ResourceControlSwitch.Load())
	defer ResourceControlInterceptor.Store(ResourceControlInterceptor.Load())
	ResourceControlSwitch.Store(true)
	probe := &crossAZTrafficProbeInterceptor{
		penaltiesByStore: map[uint64]*rmpb.Consumption{1: {WriteBytes: 64}},
	}
	var r resourceControlClient.ResourceGroupKVInterceptor = probe
	ResourceControlInterceptor.Store(&r)
	d := &LocalDirectPrewriteReq{PeerStoreID: 1, ResourceGroupName: "rg", PrimaryLock: []byte("a"), StartVersion: 42, MutationsLen: 1}
	d.Mutations[0] = LocalDirectPrewriteMutation{Key: []byte("a"), Value: []byte("1")}
	var state LocalDirectGetRCState
	require.NoError(t, BeginLocalDirectPrewriteRC(context.Background(), d, 3, 1, 40, kv.AccessLocalZone, &state))
	probe.penaltiesByStore = nil
	ctx := WithSkipOnceRequestWaitRC(context.Background(), state.FallbackRC())
	newReq := func(store uint64, replicas int64, access kv.AccessLocationType) *tikvrpc.Request {
		req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{StartVersion: 42, PrimaryLock: []byte("a"), Mutations: []*kvrpcpb.Mutation{{Key: []byte("a"), Value: []byte("1")}}})
		req.Context.Peer = &metapb.Peer{StoreId: store}
		req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "rg"}
		req.ReplicaNumber = replicas
		req.AccessLocation = access
		return req
	}
	req := newReq(2, 3, kv.AccessCrossZone)
	_, err := NewInterceptedClient(concurrentPrewriteStubClient{}).SendRequest(ctx, "store2", req, time.Second)
	require.NoError(t, err)
	require.Equal(t, float64(1), probe.consumption.KvWriteRpcCount, "1 physical fallback RPC must never double-charge KvWriteRpcCount")
	require.Equal(t, uint64(3*(3-1))+uint64(req.Prewrite().Size()), probe.writeCrossAzTrafficBytes)
	require.Nil(t, req.GetResourceControlContext().Penalty, "store 1's precharge penalty sent to store 2")

	// Same placement as the precharge: the credit covers it in full and the
	// penalty goes with it.
	probe2 := &weightedProbeInterceptor{accountingProbeInterceptor: &accountingProbeInterceptor{penalty: &rmpb.Consumption{WriteBytes: 64}}}
	var r2 resourceControlClient.ResourceGroupKVInterceptor = probe2
	ResourceControlInterceptor.Store(&r2)
	var state2 LocalDirectGetRCState
	d.StartVersion = 43
	require.NoError(t, BeginLocalDirectPrewriteRC(context.Background(), d, 3, 3, 40, kv.AccessLocalZone, &state2))
	probe2.penalty = nil
	ctx = WithSkipOnceRequestWaitRC(context.Background(), state2.FallbackRC())
	req = newReq(1, 3, kv.AccessLocalZone)
	req.Prewrite().StartVersion = 43
	_, err = NewInterceptedClient(concurrentPrewriteStubClient{}).SendRequest(ctx, "store1", req, time.Second)
	require.NoError(t, err)
	require.Equal(t, uint64(9), probe2.paid)
	require.Equal(t, uint64(9), probe2.settled)
	require.NotNil(t, req.GetResourceControlContext().Penalty)
}

type crossAZTrafficProbeInterceptor struct {
	resourceControlClient.ResourceGroupKVInterceptor
	mu                       sync.Mutex
	calc                     *resourceControlClient.KVCalculator
	calls                    int
	respCalls                int
	totalWriteBytes          uint64
	totalWeightedWriteBytes  uint64
	readCrossAzTrafficBytes  uint64
	writeCrossAzTrafficBytes uint64
	consumption              rmpb.Consumption
	penaltiesByStore         map[uint64]*rmpb.Consumption
	storeIDs                 []uint64
}

func (p *crossAZTrafficProbeInterceptor) kvCalc() *resourceControlClient.KVCalculator {
	if p.calc == nil {
		p.calc = &resourceControlClient.KVCalculator{RUConfig: resourceControlClient.DefaultRUConfig()}
	}
	return p.calc
}

func addTestConsumption(dst, delta *rmpb.Consumption) {
	if dst == nil || delta == nil {
		return
	}
	dst.RRU += delta.RRU
	dst.WRU += delta.WRU
	dst.ReadBytes += delta.ReadBytes
	dst.WriteBytes += delta.WriteBytes
	dst.TotalCpuTimeMs += delta.TotalCpuTimeMs
	dst.SqlLayerCpuTimeMs += delta.SqlLayerCpuTimeMs
	dst.KvReadRpcCount += delta.KvReadRpcCount
	dst.KvWriteRpcCount += delta.KvWriteRpcCount
	dst.ReadCrossAzTrafficBytes += delta.ReadCrossAzTrafficBytes
	dst.WriteCrossAzTrafficBytes += delta.WriteCrossAzTrafficBytes
	dst.TikvRUV2 += delta.TikvRUV2
	dst.TidbRUV2 += delta.TidbRUV2
	dst.TiflashRUV2 += delta.TiflashRUV2
}

func (p *crossAZTrafficProbeInterceptor) OnRequestWait(
	_ context.Context, _ string, req resourceControlClient.RequestInfo,
) (*rmpb.Consumption, *rmpb.Consumption, time.Duration, uint32, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	p.storeIDs = append(p.storeIDs, req.StoreID())
	c := &rmpb.Consumption{}
	p.kvCalc().BeforeKVRequest(c, req)
	if req.IsWrite() {
		replicas := uint64(max(req.ReplicaNumber(), 1))
		p.totalWriteBytes += req.WriteBytes()
		p.totalWeightedWriteBytes += req.WriteBytes() * replicas
	}
	addTestConsumption(&p.consumption, c)
	p.readCrossAzTrafficBytes = p.consumption.ReadCrossAzTrafficBytes
	p.writeCrossAzTrafficBytes = p.consumption.WriteCrossAzTrafficBytes
	var pen *rmpb.Consumption
	if p.penaltiesByStore != nil {
		pen = p.penaltiesByStore[req.StoreID()]
	}
	return c, pen, 0, 8, nil
}

func (p *crossAZTrafficProbeInterceptor) OnResponseWait(
	_ context.Context, _ string, req resourceControlClient.RequestInfo, resp resourceControlClient.ResponseInfo,
) (*rmpb.Consumption, time.Duration, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.respCalls++
	c := &rmpb.Consumption{}
	p.kvCalc().AfterKVRequest(c, req, resp)
	addTestConsumption(&p.consumption, c)
	p.readCrossAzTrafficBytes = p.consumption.ReadCrossAzTrafficBytes
	p.writeCrossAzTrafficBytes = p.consumption.WriteCrossAzTrafficBytes
	return c, 0, nil
}

func (p *crossAZTrafficProbeInterceptor) IsBackgroundRequest(_ context.Context, _, _ string) bool {
	return false
}

func (p *crossAZTrafficProbeInterceptor) ReportConsumption(_ string, delta *rmpb.Consumption) {
	if delta == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	addTestConsumption(&p.consumption, delta)
	p.readCrossAzTrafficBytes = p.consumption.ReadCrossAzTrafficBytes
	p.writeCrossAzTrafficBytes = p.consumption.WriteCrossAzTrafficBytes
}

type stubGetAndPrewriteClient struct {
	emptyClient
	getVal []byte
}

func (c stubGetAndPrewriteClient) SendRequest(_ context.Context, _ string, req *tikvrpc.Request, _ time.Duration) (*tikvrpc.Response, error) {
	if req.Type == tikvrpc.CmdGet {
		return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: c.getVal}}, nil
	}
	return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}}, nil
}

func (c stubGetAndPrewriteClient) SendRequestAsync(_ context.Context, _ string, req *tikvrpc.Request, cb async.Callback[*tikvrpc.Response]) {
	resp, err := c.SendRequest(context.Background(), "", req, time.Second)
	cb.Schedule(resp, err)
}

func TestPrewriteAndGetFallbackCrossAZTrafficAccounting(t *testing.T) {
	defer ResourceControlSwitch.Store(ResourceControlSwitch.Load())
	defer ResourceControlInterceptor.Store(ResourceControlInterceptor.Load())
	ResourceControlSwitch.Store(true)
	cfg := resourceControlClient.DefaultRUConfig()

	t.Run("PrewriteLocalToCrossSameReplicas", func(t *testing.T) {
		probe := &crossAZTrafficProbeInterceptor{
			penaltiesByStore: map[uint64]*rmpb.Consumption{
				1: {WriteBytes: 11, WriteCrossAzTrafficBytes: 13},
				2: {WriteBytes: 22, WriteCrossAzTrafficBytes: 29},
			},
		}
		var r resourceControlClient.ResourceGroupKVInterceptor = probe
		ResourceControlInterceptor.Store(&r)

		d := &LocalDirectPrewriteReq{
			PeerStoreID:       1,
			ResourceGroupName: "rg",
			PrimaryLock:       []byte("a"),
			StartVersion:      101,
			MutationsLen:      1,
		}
		d.Mutations[0] = LocalDirectPrewriteMutation{Key: []byte("a"), Value: []byte("1")}
		var state LocalDirectGetRCState
		require.NoError(t, BeginLocalDirectPrewriteRC(context.Background(), d, 3, 3, 40, kv.AccessLocalZone, &state))
		require.Equal(t, uint64(3), probe.totalWriteBytes)
		require.Equal(t, uint64(6), probe.writeCrossAzTrafficBytes) // 3 * (3 - 1)

		ctx := WithSkipOnceRequestWaitRC(context.Background(), state.FallbackRC())
		pw := &kvrpcpb.PrewriteRequest{
			StartVersion: 101,
			PrimaryLock:  []byte("a"),
			Mutations:    []*kvrpcpb.Mutation{{Key: []byte("a"), Value: []byte("1")}},
		}
		req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, pw)
		req.Context.Peer = &metapb.Peer{StoreId: 2}
		req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "rg"}
		req.ReplicaNumber = 3
		req.AccessLocation = kv.AccessCrossZone

		_, err := NewInterceptedClient(concurrentPrewriteStubClient{}).SendRequest(ctx, "store2", req, time.Second)
		require.NoError(t, err)

		require.Equal(t, 1, probe.calls, "1-RPC fallback must not call OnRequestWait a second time")
		require.Equal(t, 1, probe.respCalls)
		require.Equal(t, float64(1), probe.consumption.KvWriteRpcCount, "1 physical write RPC must charge KvWriteRpcCount == 1")
		wantWRU := (1.7 + float64(cfg.WriteBytesCost)*3) * 3
		require.InDelta(t, wantWRU, probe.consumption.WRU, 1e-12, "must charge 5.1 base WRU once, never 10.2 WRU")
		require.Equal(t, uint64(3), probe.totalWriteBytes, "fallback must not double-charge write bytes")
		require.Equal(t, uint64(9), probe.totalWeightedWriteBytes, "fallback must not double-charge weighted write bytes")
		require.Equal(t, float64(3), probe.consumption.WriteBytes)
		expectedCrossAZ := uint64(3*(3-1)) + uint64(pw.Size())
		require.Equal(t, expectedCrossAZ, probe.writeCrossAzTrafficBytes)
		require.Nil(t, req.GetResourceControlContext().Penalty, "store 1 precharge penalty must never leak to store 2")
	})

	t.Run("PrewriteUnknownToLocalAndCrossSameReplicas", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			toAccess kv.AccessLocationType
			wantReq  bool
		}{
			{name: "UnknownToLocal", toAccess: kv.AccessLocalZone, wantReq: false},
			{name: "UnknownToCross", toAccess: kv.AccessCrossZone, wantReq: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				probe := &crossAZTrafficProbeInterceptor{}
				var r resourceControlClient.ResourceGroupKVInterceptor = probe
				ResourceControlInterceptor.Store(&r)

				d := &LocalDirectPrewriteReq{
					PeerStoreID:       1,
					ResourceGroupName: "rg",
					PrimaryLock:       []byte("a"),
					StartVersion:      102,
					MutationsLen:      1,
				}
				d.Mutations[0] = LocalDirectPrewriteMutation{Key: []byte("a"), Value: []byte("1")}
				var state LocalDirectGetRCState
				require.NoError(t, BeginLocalDirectPrewriteRC(context.Background(), d, 3, 3, 40, kv.AccessUnknown, &state))
				require.Equal(t, uint64(3), probe.totalWriteBytes)
				require.Equal(t, uint64(0), probe.writeCrossAzTrafficBytes)

				ctx := WithSkipOnceRequestWaitRC(context.Background(), state.FallbackRC())
				pw := &kvrpcpb.PrewriteRequest{
					StartVersion: 102,
					PrimaryLock:  []byte("a"),
					Mutations:    []*kvrpcpb.Mutation{{Key: []byte("a"), Value: []byte("1")}},
				}
				req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, pw)
				req.Context.Peer = &metapb.Peer{StoreId: 1}
				req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "rg"}
				req.ReplicaNumber = 3
				req.AccessLocation = tc.toAccess

				_, err := NewInterceptedClient(concurrentPrewriteStubClient{}).SendRequest(ctx, "store1", req, time.Second)
				require.NoError(t, err)

				require.Equal(t, 1, probe.calls, "1-RPC fallback must not call OnRequestWait a second time")
				require.Equal(t, float64(1), probe.consumption.KvWriteRpcCount)
				wantWRU := (1.7 + float64(cfg.WriteBytesCost)*3) * 3
				require.InDelta(t, wantWRU, probe.consumption.WRU, 1e-12)
				require.Equal(t, uint64(3), probe.totalWriteBytes, "must not double-charge write bytes")
				wantCrossAZ := uint64(3 * (3 - 1))
				if tc.wantReq {
					wantCrossAZ += uint64(pw.Size())
				}
				require.Equal(t, wantCrossAZ, probe.writeCrossAzTrafficBytes)
			})
		}
	})

	t.Run("CmdGetLocalToCrossIncrementsReadCrossAZ", func(t *testing.T) {
		probe := &crossAZTrafficProbeInterceptor{
			penaltiesByStore: map[uint64]*rmpb.Consumption{
				1: {ReadBytes: 10, ReadCrossAzTrafficBytes: 15},
				2: {ReadBytes: 20, ReadCrossAzTrafficBytes: 25},
			},
		}
		var r resourceControlClient.ResourceGroupKVInterceptor = probe
		ResourceControlInterceptor.Store(&r)

		d := &LocalDirectGetReq{
			PeerStoreID:       1,
			Key:               []byte("k1"),
			Version:           55,
			ResourceGroupName: "rg",
		}
		var state LocalDirectGetRCState
		require.NoError(t, BeginLocalDirectGetRC(context.Background(), d, kv.AccessLocalZone, &state))
		require.Equal(t, uint64(0), probe.readCrossAzTrafficBytes)

		ctx := WithSkipOnceRequestWaitRC(context.Background(), state.FallbackRC())
		req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("k1"), Version: 55})
		req.Context.Peer = &metapb.Peer{StoreId: 2}
		req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "rg"}
		req.AccessLocation = kv.AccessCrossZone

		stubCli := stubGetAndPrewriteClient{getVal: []byte("cross-zone-value")}
		resp, err := NewInterceptedClient(stubCli).SendRequest(ctx, "store2", req, time.Second)
		require.NoError(t, err)

		require.Equal(t, 1, probe.calls, "1-RPC CmdGet fallback must never call OnRequestWait a second time")
		require.Equal(t, 1, probe.respCalls)
		require.Equal(t, float64(1), probe.consumption.KvReadRpcCount, "1 physical read RPC must charge KvReadRpcCount == 1")
		require.InDelta(t, 0.475, probe.consumption.RRU, 1e-12, "must charge 0.475 base RRU once, never 0.95 RRU")
		require.Equal(t, uint64(0), probe.totalWriteBytes)
		require.Equal(t, uint64(req.GetSize())+uint64(resp.GetSize()), probe.readCrossAzTrafficBytes)
		require.Nil(t, req.GetResourceControlContext().Penalty, "store 1 precharge penalty must never leak to store 2")
	})
}

func TestRealKVCalculatorFallbackSingleAndSplitPrewriteAccounting(t *testing.T) {
	defer ResourceControlSwitch.Store(ResourceControlSwitch.Load())
	defer ResourceControlInterceptor.Store(ResourceControlInterceptor.Load())
	ResourceControlSwitch.Store(true)
	cfg := resourceControlClient.DefaultRUConfig()

	// 1. 1-RPC Prewrite fallback to Store 2 (AccessLocalZone -> AccessCrossZone),
	// verified for both synchronous SendRequest and asynchronous SendRequestAsync.
	for _, isAsync := range []bool{false, true} {
		name := "SingleRPCFallbackStore1LocalToStore2CrossSync"
		if isAsync {
			name = "SingleRPCFallbackStore1LocalToStore2CrossAsync"
		}
		t.Run(name, func(t *testing.T) {
			probe := &crossAZTrafficProbeInterceptor{
				penaltiesByStore: map[uint64]*rmpb.Consumption{
					1: {WriteBytes: 50, TotalCpuTimeMs: 4},
				},
			}
			var r resourceControlClient.ResourceGroupKVInterceptor = probe
			ResourceControlInterceptor.Store(&r)

			// Precharge 2 mutations on Store 1 (local zone, 3 replicas):
			// primary="pk"(2) + "pk":"val1"(6) + "sk":"val2"(6) = 14 writeBytes.
			pw := &kvrpcpb.PrewriteRequest{
				StartVersion: 501,
				PrimaryLock:  []byte("pk"),
				Mutations: []*kvrpcpb.Mutation{
					{Key: []byte("pk"), Value: []byte("val1")},
					{Key: []byte("sk"), Value: []byte("val2")},
				},
			}
			wBytes, reqSize := resourcecontrol.ComputePrewriteMetrics(pw)
			require.Equal(t, int64(14), wBytes)

			d := &LocalDirectPrewriteReq{
				PeerStoreID:       1,
				ResourceGroupName: "rg",
				PrimaryLock:       []byte("pk"),
				StartVersion:      501,
				MutationsLen:      2,
			}
			d.Mutations[0] = LocalDirectPrewriteMutation{Key: []byte("pk"), Value: []byte("val1")}
			d.Mutations[1] = LocalDirectPrewriteMutation{Key: []byte("sk"), Value: []byte("val2")}

			ruDetails := util.NewRUDetails()
			baseCtx := context.WithValue(context.Background(), util.RUDetailsCtxKey, ruDetails)
			var state LocalDirectGetRCState
			require.NoError(t, BeginLocalDirectPrewriteRC(baseCtx, d, wBytes, 3, reqSize, kv.AccessLocalZone, &state))

			ctx := WithSkipOnceRequestWaitRC(baseCtx, state.FallbackRC())
			req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, pw)
			req.Context.Peer = &metapb.Peer{StoreId: 2}
			req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "rg"}
			req.ReplicaNumber = 3
			req.AccessLocation = kv.AccessCrossZone

			ic := NewInterceptedClient(stubGetAndPrewriteClient{})
			if !isAsync {
				_, err := ic.SendRequest(ctx, "store2", req, time.Second)
				require.NoError(t, err)
			} else {
				rl := async.NewRunLoop()
				var asyncErr error
				ic.SendRequestAsync(ctx, "store2", req, async.NewCallback(rl, func(_ *tikvrpc.Response, err error) {
					asyncErr = err
				}))
				_, err := rl.Exec(context.Background())
				require.NoError(t, err)
				require.NoError(t, asyncErr)
			}

			// Compute exact baseline from PD's real KVCalculator for 1 cross-zone RPC.
			baselineCalc := &resourceControlClient.KVCalculator{RUConfig: cfg}
			baselineReqInfo := resourcecontrol.MakeRequestInfo(req)
			baselineRespInfo := resourcecontrol.MakeResponseInfo(&tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}})
			baseline := &rmpb.Consumption{}
			baselineCalc.BeforeKVRequest(baseline, baselineReqInfo)
			baselineCalc.AfterKVRequest(baseline, baselineReqInfo, baselineRespInfo)

			require.Equal(t, float64(1), probe.consumption.KvWriteRpcCount)
			require.InDelta(t, (1.7+float64(cfg.WriteBytesCost)*float64(wBytes))*3, probe.consumption.WRU, 1e-12)
			require.InDelta(t, baseline.WRU, probe.consumption.WRU, 1e-12)
			require.InDelta(t, baseline.WRU, ruDetails.WRU(), 1e-12)
			require.Equal(t, baseline.WriteBytes, probe.consumption.WriteBytes)
			require.Equal(t, baseline.WriteCrossAzTrafficBytes, probe.consumption.WriteCrossAzTrafficBytes)
			require.Nil(t, req.GetResourceControlContext().Penalty)
		})
	}

	// 2. 1-to-2 region-split Prewrite fallback on Store 1 (sameStore, 2 keys split
	// across 2 regions), verified in both shard arrival orders and both with/without
	// duplicated PrimaryLock bytes on shard 2.
	for _, reverseOrder := range []bool{false, true} {
		for _, shard2CarriesPrimary := range []bool{true, false} {
			secondaryPrimary := []byte(nil)
			if shard2CarriesPrimary {
				secondaryPrimary = []byte("pk")
			}
			probe := &crossAZTrafficProbeInterceptor{
				penaltiesByStore: map[uint64]*rmpb.Consumption{
					1: {WriteBytes: 77},
				},
			}
			var r resourceControlClient.ResourceGroupKVInterceptor = probe
			ResourceControlInterceptor.Store(&r)

			d := &LocalDirectPrewriteReq{
				PeerStoreID:       1,
				ResourceGroupName: "rg",
				PrimaryLock:       []byte("pk"),
				StartVersion:      601,
				MutationsLen:      2,
			}
			d.Mutations[0] = LocalDirectPrewriteMutation{Key: []byte("pk"), Value: []byte("v1")}
			d.Mutations[1] = LocalDirectPrewriteMutation{Key: []byte("zk"), Value: []byte("v22")}
			// Precharged: primary="pk"(2) + "pk":"v1"(4) + "zk":"v22"(5) = 11 writeBytes.
			var state LocalDirectGetRCState
			require.NoError(t, BeginLocalDirectPrewriteRC(context.Background(), d, 11, 3, 48, kv.AccessLocalZone, &state))
			// Clear store penalty table after precharge (mirroring PD resetting storeCounter).
			probe.penaltiesByStore = nil

			ctx := WithSkipOnceRequestWaitRC(context.Background(), state.FallbackRC())
			pw1 := &kvrpcpb.PrewriteRequest{
				StartVersion: 601,
				PrimaryLock:  []byte("pk"),
				Mutations:    []*kvrpcpb.Mutation{{Key: []byte("pk"), Value: []byte("v1")}},
			}
			pw2 := &kvrpcpb.PrewriteRequest{
				StartVersion: 601,
				PrimaryLock:  secondaryPrimary,
				Mutations:    []*kvrpcpb.Mutation{{Key: []byte("zk"), Value: []byte("v22")}},
			}
			w1, _ := resourcecontrol.ComputePrewriteMetrics(pw1)
			w2, _ := resourcecontrol.ComputePrewriteMetrics(pw2)

			mkReq := func(pw *kvrpcpb.PrewriteRequest) *tikvrpc.Request {
				req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, pw)
				req.Context.Peer = &metapb.Peer{StoreId: 1}
				req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "rg"}
				req.ReplicaNumber = 3
				req.AccessLocation = kv.AccessLocalZone
				return req
			}
			req1, req2 := mkReq(pw1), mkReq(pw2)
			ic := NewInterceptedClient(stubGetAndPrewriteClient{})
			if !reverseOrder {
				_, err := ic.SendRequest(ctx, "store1", req1, time.Second)
				require.NoError(t, err)
				_, err = ic.SendRequest(ctx, "store1", req2, time.Second)
				require.NoError(t, err)
			} else {
				_, err := ic.SendRequest(ctx, "store1", req2, time.Second)
				require.NoError(t, err)
				_, err = ic.SendRequest(ctx, "store1", req1, time.Second)
				require.NoError(t, err)
			}

			penalties := 0
			if req1.GetResourceControlContext().Penalty != nil {
				penalties++
			}
			if req2.GetResourceControlContext().Penalty != nil {
				penalties++
			}
			require.Equal(t, 1, penalties, "precharged store-1 penalty must attach exactly once across split shards")

			// Compute exact baseline from PD's real KVCalculator for the 2 physical Prewrite RPCs.
			baselineCalc := &resourceControlClient.KVCalculator{RUConfig: cfg}
			baseline := &rmpb.Consumption{}
			emptyResp := resourcecontrol.MakeResponseInfo(&tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{}})
			for _, rReq := range []*tikvrpc.Request{req1, req2} {
				ri := resourcecontrol.MakeRequestInfo(rReq)
				baselineCalc.BeforeKVRequest(baseline, ri)
				baselineCalc.AfterKVRequest(baseline, ri, emptyResp)
			}

			require.Equal(t, float64(2), probe.consumption.KvWriteRpcCount, "2 physical Prewrite RPCs must charge KvWriteRpcCount == 2")
			wantWRU := 2*5.1 + float64(cfg.WriteBytesCost)*float64(w1+w2)*3
			require.InDelta(t, wantWRU, probe.consumption.WRU, 1e-12)
			require.InDelta(t, baseline.WRU, probe.consumption.WRU, 1e-12)
			require.Equal(t, float64(w1+w2), probe.consumption.WriteBytes)
			require.Equal(t, baseline.WriteCrossAzTrafficBytes, probe.consumption.WriteCrossAzTrafficBytes)
		}
	}
}

func TestMergeConsumptionPenaltyAllFields(t *testing.T) {
	a := &rmpb.Consumption{
		RRU:                      1.5,
		WRU:                      2.5,
		ReadBytes:                10,
		WriteBytes:               20,
		TotalCpuTimeMs:           30,
		SqlLayerCpuTimeMs:        40,
		KvReadRpcCount:           5,
		KvWriteRpcCount:          6,
		ReadCrossAzTrafficBytes:  70,
		WriteCrossAzTrafficBytes: 80,
		TikvRUV2:                 9.25,
		TidbRUV2:                 10.5,
		TiflashRUV2:              11.75,
	}
	b := &rmpb.Consumption{
		RRU:                      0.5,
		WRU:                      1.5,
		ReadBytes:                1,
		WriteBytes:               2,
		TotalCpuTimeMs:           3,
		SqlLayerCpuTimeMs:        4,
		KvReadRpcCount:           7,
		KvWriteRpcCount:          8,
		ReadCrossAzTrafficBytes:  7,
		WriteCrossAzTrafficBytes: 8,
		TikvRUV2:                 0.75,
		TidbRUV2:                 1.5,
		TiflashRUV2:              2.25,
	}
	got := mergeConsumptionPenalty(a, b)
	require.Equal(t, &rmpb.Consumption{
		RRU:                      2.0,
		WRU:                      4.0,
		ReadBytes:                11,
		WriteBytes:               22,
		TotalCpuTimeMs:           33,
		SqlLayerCpuTimeMs:        44,
		KvReadRpcCount:           12,
		KvWriteRpcCount:          14,
		ReadCrossAzTrafficBytes:  77,
		WriteCrossAzTrafficBytes: 88,
		TikvRUV2:                 10.0,
		TidbRUV2:                 12.0,
		TiflashRUV2:              14.0,
	}, got)
	require.Same(t, a, mergeConsumptionPenalty(a, nil))
	require.Same(t, b, mergeConsumptionPenalty(nil, b))
}

func TestAuditSplitRetry(t *testing.T) {
	defer ResourceControlSwitch.Store(ResourceControlSwitch.Load())
	defer ResourceControlInterceptor.Store(ResourceControlInterceptor.Load())
	ResourceControlSwitch.Store(true)
	for _, order := range []string{"aaz", "zza", "azz", "zaa"} {
		for _, replicas := range []int64{3, 5} {
			t.Run(fmt.Sprintf("%s-3-to-%d", order, replicas), func(t *testing.T) {
				probe := &crossAZTrafficProbeInterceptor{penaltiesByStore: map[uint64]*rmpb.Consumption{1: {WriteBytes: 1}}}
				var rcI resourceControlClient.ResourceGroupKVInterceptor = probe
				ResourceControlInterceptor.Store(&rcI)
				d := &LocalDirectPrewriteReq{PeerStoreID: 1, ResourceGroupName: "rg", PrimaryLock: []byte("a"), StartVersion: 22, MutationsLen: 2}
				d.Mutations[0] = LocalDirectPrewriteMutation{Key: []byte("a"), Value: []byte("v1")}
				d.Mutations[1] = LocalDirectPrewriteMutation{Key: []byte("z"), Value: []byte("v2")}
				var state LocalDirectGetRCState
				require.NoError(t, BeginLocalDirectPrewriteRC(context.Background(), d, 7, 3, 40, kv.AccessLocalZone, &state))
				probe.penaltiesByStore = nil
				ctx := WithSkipOnceRequestWaitRC(context.Background(), state.FallbackRC())
				ic := NewInterceptedClient(stubGetAndPrewriteClient{})
				baseline := &rmpb.Consumption{}
				penalties := 0
				for _, k := range order {
					m := d.Mutations[0]
					if k == 'z' {
						m = d.Mutations[1]
					}
					req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{StartVersion: 22, PrimaryLock: d.PrimaryLock, Mutations: []*kvrpcpb.Mutation{{Key: m.Key, Value: m.Value}}})
					req.Context.Peer = &metapb.Peer{StoreId: 1}
					req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "rg"}
					req.AccessLocation = kv.AccessLocalZone
					req.ReplicaNumber = replicas
					ri := resourcecontrol.MakeRequestInfo(req)
					probe.kvCalc().BeforeKVRequest(baseline, ri)
					resp, err := ic.SendRequest(ctx, "store1", req, time.Second)
					require.NoError(t, err)
					if req.ResourceControlContext.Penalty != nil {
						penalties++
					}
					probe.kvCalc().AfterKVRequest(baseline, ri, resourcecontrol.MakeResponseInfo(resp))
				}
				got := &probe.consumption
				t.Logf("sent=%s paidRPC=%g wantRPC=%g paidWRU=%.10g wantWRU=%.10g paidBytes=%g wantBytes=%g penaltyCount=%d", order, got.KvWriteRpcCount, baseline.KvWriteRpcCount, got.WRU, baseline.WRU, got.WriteBytes, baseline.WriteBytes, penalties)
				require.Equal(t, 1, penalties)
				require.Equal(t, baseline.KvWriteRpcCount, got.KvWriteRpcCount)
				require.InDelta(t, baseline.WRU, got.WRU, 1e-12)
				require.Equal(t, baseline.WriteBytes, got.WriteBytes)
			})
		}
	}
}

type auditProvider struct{ resourceControlClient.ResourceGroupProvider }

func (auditProvider) Get(context.Context, []byte, ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	return &meta_storagepb.GetResponse{}, nil
}

func (auditProvider) GetResourceGroup(_ context.Context, name string, _ ...pd.GetResourceGroupOption) (*rmpb.ResourceGroup, error) {
	return &rmpb.ResourceGroup{Name: name, Mode: rmpb.GroupMode_RUMode, RUSettings: &rmpb.GroupRequestUnitSettings{RU: &rmpb.TokenBucket{Settings: &rmpb.TokenLimitSettings{FillRate: 1000000, BurstLimit: -1}}}}, nil
}

func auditReq(id uint64) *tikvrpc.Request {
	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("k1"), Version: 55})
	req.Context.Peer = &metapb.Peer{StoreId: id}
	req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "default"}
	req.AccessLocation = kv.AccessLocalZone
	if id == 2 {
		req.AccessLocation = kv.AccessCrossZone
	}
	return req
}

func auditGetMiss(t *testing.T, ctx context.Context) context.Context {
	var state LocalDirectGetRCState
	d := &LocalDirectGetReq{PeerStoreID: 1, Key: []byte("k1"), Version: 55, ResourceGroupName: "default"}
	require.NoError(t, BeginLocalDirectGetRC(ctx, d, kv.AccessLocalZone, &state))
	return WithSkipOnceRequestWaitRC(ctx, state.FallbackRC())
}

func TestAuditCrossAZPenalty(t *testing.T) {
	defer ResourceControlSwitch.Store(ResourceControlSwitch.Load())
	defer ResourceControlInterceptor.Store(ResourceControlInterceptor.Load())
	ResourceControlSwitch.Store(true)
	for _, miss := range []bool{false, true} {
		t.Run(fmt.Sprintf("directMiss=%v", miss), func(t *testing.T) {
			ctx := context.Background()
			ctrl, err := resourceControlClient.NewResourceGroupController(ctx, 1, auditProvider{}, nil, 0)
			require.NoError(t, err)
			var r resourceControlClient.ResourceGroupKVInterceptor = ctrl
			ResourceControlInterceptor.Store(&r)
			ic := NewInterceptedClient(stubGetAndPrewriteClient{getVal: []byte("value")})
			_, err = ic.SendRequest(ctx, "store3", auditReq(3), time.Second)
			require.NoError(t, err)
			crossCtx := ctx
			if miss {
				crossCtx = auditGetMiss(t, ctx)
			}
			req := auditReq(2)
			resp, err := ic.SendRequest(crossCtx, "store2", req, time.Second)
			require.NoError(t, err)
			check := auditReq(3)
			_, err = ic.SendRequest(ctx, "store3", check, time.Second)
			require.NoError(t, err)
			got := check.GetResourceControlContext().GetPenalty()
			expected := uint64(req.GetSize() + resp.GetSize())
			t.Logf("wireRequest=%d wireResponse=%d nextStorePenaltyBytes=%d wanted=%d nextStorePenaltyRPC=%g", req.GetSize(), resp.GetSize(), got.GetReadCrossAzTrafficBytes(), expected, got.GetKvReadRpcCount())
			require.Equal(t, expected, got.GetReadCrossAzTrafficBytes())
		})
	}
}

type auditDropResponse struct {
	stubGetAndPrewriteClient
	received int
}

func (s *auditDropResponse) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, d time.Duration) (*tikvrpc.Response, error) {
	resp, err := s.stubGetAndPrewriteClient.SendRequest(ctx, addr, req, d)
	s.received++
	if s.received == 1 {
		return nil, errors.New("simulated transport loss after receipt")
	}
	return resp, err
}

func (s *auditDropResponse) SendRequestAsync(ctx context.Context, addr string, req *tikvrpc.Request, cb async.Callback[*tikvrpc.Response]) {
	resp, err := s.SendRequest(ctx, addr, req, time.Second)
	cb.Schedule(resp, err)
}

func TestAuditCrossAZRetry(t *testing.T) {
	defer ResourceControlSwitch.Store(ResourceControlSwitch.Load())
	defer ResourceControlInterceptor.Store(ResourceControlInterceptor.Load())
	ResourceControlSwitch.Store(true)
	for _, miss := range []bool{false, true} {
		for _, isAsync := range []bool{false, true} {
			t.Run(fmt.Sprintf("directMiss=%v/async=%v", miss, isAsync), func(t *testing.T) {
				ctx := context.Background()
				probe := &crossAZTrafficProbeInterceptor{}
				var r resourceControlClient.ResourceGroupKVInterceptor = probe
				ResourceControlInterceptor.Store(&r)
				ls := &auditDropResponse{stubGetAndPrewriteClient: stubGetAndPrewriteClient{getVal: []byte("value")}}
				ic := NewInterceptedClient(ls)
				if miss {
					ctx = auditGetMiss(t, ctx)
				}
				baseline := &rmpb.Consumption{}
				for i := 0; i < 2; i++ {
					req := auditReq(2)
					ri := resourcecontrol.MakeRequestInfo(req)
					probe.kvCalc().BeforeKVRequest(baseline, ri)
					var resp *tikvrpc.Response
					var err error
					if !isAsync {
						resp, err = ic.SendRequest(ctx, "store2", req, time.Second)
					} else {
						rl := async.NewRunLoop()
						ic.SendRequestAsync(ctx, "store2", req, async.NewCallback(rl, func(res *tikvrpc.Response, e error) { resp = res; err = e }))
						_, loopErr := rl.Exec(context.Background())
						require.NoError(t, loopErr)
					}
					if i == 0 {
						require.Error(t, err)
						require.Nil(t, resp)
					} else {
						require.NoError(t, err)
						probe.kvCalc().AfterKVRequest(baseline, ri, resourcecontrol.MakeResponseInfo(resp))
					}
				}
				got := &probe.consumption
				t.Logf("received=%d paidRPC=%g wantRPC=%g paidRRU=%g wantRRU=%g chargedAZ=%d wantAZ=%d", ls.received, got.KvReadRpcCount, baseline.KvReadRpcCount, got.RRU, baseline.RRU, got.ReadCrossAzTrafficBytes, baseline.ReadCrossAzTrafficBytes)
				require.Equal(t, baseline.KvReadRpcCount, got.KvReadRpcCount)
				require.Equal(t, baseline.RRU, got.RRU)
				require.Equal(t, baseline.ReadCrossAzTrafficBytes, got.ReadCrossAzTrafficBytes)
			})
		}
	}
}

func TestAuditCrossAZWritePenalty(t *testing.T) {
	defer ResourceControlSwitch.Store(ResourceControlSwitch.Load())
	defer ResourceControlInterceptor.Store(ResourceControlInterceptor.Load())
	ResourceControlSwitch.Store(true)
	for _, initial := range []kv.AccessLocationType{kv.AccessUnknown, kv.AccessLocalZone} {
		for _, cross := range []bool{false, true} {
			t.Run(fmt.Sprintf("unknown=%v/cross=%v", initial == kv.AccessUnknown, cross), func(t *testing.T) {
				ctx := context.Background()
				ctrl, err := resourceControlClient.NewResourceGroupController(ctx, 1, auditProvider{}, nil, 0)
				require.NoError(t, err)
				var r resourceControlClient.ResourceGroupKVInterceptor = ctrl
				ResourceControlInterceptor.Store(&r)
				ic := NewInterceptedClient(stubGetAndPrewriteClient{})
				_, err = ic.SendRequest(ctx, "store3", auditReq(3), time.Second)
				require.NoError(t, err)
				d := &LocalDirectPrewriteReq{PeerStoreID: 1, ResourceGroupName: "default", PrimaryLock: []byte("a"), StartVersion: 22, MutationsLen: 1}
				d.Mutations[0] = LocalDirectPrewriteMutation{Key: []byte("a"), Value: []byte("x")}
				var state LocalDirectGetRCState
				require.NoError(t, BeginLocalDirectPrewriteRC(ctx, d, 3, 3, 40, initial, &state))
				preCtx := WithSkipOnceRequestWaitRC(ctx, state.FallbackRC())
				req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{StartVersion: 22, PrimaryLock: d.PrimaryLock, Mutations: []*kvrpcpb.Mutation{{Key: []byte("a"), Value: []byte("x")}}})
				req.Context.Peer = &metapb.Peer{StoreId: 2}
				req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "default"}
				req.ReplicaNumber = 3
				req.AccessLocation = kv.AccessLocalZone
				if cross {
					req.AccessLocation = kv.AccessCrossZone
				}
				resp, err := ic.SendRequest(preCtx, "store2", req, time.Second)
				require.NoError(t, err)
				check := auditReq(3)
				_, err = ic.SendRequest(ctx, "store3", check, time.Second)
				require.NoError(t, err)
				got := check.GetResourceControlContext().GetPenalty()
				expected := uint64(6)
				if cross {
					expected += uint64(req.GetSize() + resp.GetSize())
				}
				t.Logf("unknown=%v cross=%v writePenaltyAZ=%d wanted=%d rpc=%g", initial == kv.AccessUnknown, cross, got.GetWriteCrossAzTrafficBytes(), expected, got.GetKvWriteRpcCount())
				require.Equal(t, expected, got.GetWriteCrossAzTrafficBytes())
			})
		}
	}
}


type auditCappedGroupProvider struct {
	auditProvider
	cap uint64
}

func (p auditCappedGroupProvider) GetResourceGroup(_ context.Context, name string, _ ...pd.GetResourceGroupOption) (*rmpb.ResourceGroup, error) {
	return &rmpb.ResourceGroup{
		Name: name,
		Mode: rmpb.GroupMode_RUMode,
		RUSettings: &rmpb.GroupRequestUnitSettings{
			RU: &rmpb.TokenBucket{
				Settings: &rmpb.TokenLimitSettings{
					FillRate:   p.cap,
					BurstLimit: 0,
				},
			},
		},
	}, nil
}

type auditCountedPrewriteSink struct {
	stubGetAndPrewriteClient
	n int
}

func (s *auditCountedPrewriteSink) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, d time.Duration) (*tikvrpc.Response, error) {
	s.n++
	return s.stubGetAndPrewriteClient.SendRequest(ctx, addr, req, d)
}

func setupAuditCappedRC(t *testing.T, limit uint64) (context.Context, *resourceControlClient.ResourceGroupsController, *util.RUDetails) {
	t.Helper()
	old := ResourceControlInterceptor.Load()
	sw := ResourceControlSwitch.Load()
	ResourceControlSwitch.Store(true)
	t.Cleanup(func() {
		ResourceControlInterceptor.Store(old)
		ResourceControlSwitch.Store(sw)
	})
	rd := util.NewRUDetails()
	ctx := context.WithValue(context.Background(), util.RUDetailsCtxKey, rd)
	ctrl, err := resourceControlClient.NewResourceGroupController(ctx, 1, auditCappedGroupProvider{cap: limit}, nil, 0)
	require.NoError(t, err)
	var r resourceControlClient.ResourceGroupKVInterceptor = ctrl
	ResourceControlInterceptor.Store(&r)
	return ctx, ctrl, rd
}

func makeAuditPrewriteReq(key string, replicas int64) *tikvrpc.Request {
	req := tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{
		StartVersion: 22,
		PrimaryLock:  []byte("a"),
		Mutations:    []*kvrpcpb.Mutation{{Key: []byte(key), Value: []byte("x")}},
	})
	req.Context.Peer = &metapb.Peer{StoreId: 1}
	req.ResourceControlContext = &kvrpcpb.ResourceControlContext{ResourceGroupName: "default"}
	req.ReplicaNumber = replicas
	req.AccessLocation = kv.AccessLocalZone
	return req
}

func prechargeAuditDirectPrewrite(t *testing.T, ctx context.Context, replicas int64, split bool) context.Context {
	t.Helper()
	d := &LocalDirectPrewriteReq{
		PeerStoreID:       1,
		ResourceGroupName: "default",
		PrimaryLock:       []byte("a"),
		StartVersion:      22,
		MutationsLen:      1,
	}
	d.Mutations[0] = LocalDirectPrewriteMutation{Key: []byte("a"), Value: []byte("x")}
	size := int64(3)
	if split {
		d.MutationsLen = 2
		d.Mutations[1] = LocalDirectPrewriteMutation{Key: []byte("z"), Value: []byte("x")}
		size = 5
	}
	var state LocalDirectGetRCState
	require.NoError(t, BeginLocalDirectPrewriteRC(ctx, d, size, replicas, 40, kv.AccessLocalZone, &state))
	return WithSkipOnceRequestWaitRC(ctx, state.FallbackRC())
}

func calcAuditPrewriteBaseline(ctrl *resourceControlClient.ResourceGroupsController, req *tikvrpc.Request) *rmpb.Consumption {
	calc := resourceControlClient.KVCalculator{RUConfig: ctrl.GetConfig()}
	var cost rmpb.Consumption
	calc.BeforeKVRequest(&cost, resourcecontrol.MakeRequestInfo(req))
	return &cost
}

func TestAuditPrewriteFallbackLimiterAdmission(t *testing.T) {
	for _, pair := range [][2]int64{{0, 1}, {1, 1}, {3, 1}, {0, 3}, {3, 3}, {1, 3}} {
		t.Run(fmt.Sprintf("%d-to-%d", pair[0], pair[1]), func(t *testing.T) {
			ctx, ctrl, rd := setupAuditCappedRC(t, 7)
			first := makeAuditPrewriteReq("a", pair[1])
			next := makeAuditPrewriteReq("b", 2)
			expected := calcAuditPrewriteBaseline(ctrl, first).WRU
			nextWRU := calcAuditPrewriteBaseline(ctrl, next).WRU
			s := &auditCountedPrewriteSink{}
			ic := NewInterceptedClient(s)
			directCtx := ctx
			if pair[0] > 0 {
				directCtx = prechargeAuditDirectPrewrite(t, ctx, pair[0], false)
			}
			_, err := ic.SendRequest(directCtx, "store1", first, time.Second)
			require.NoError(t, err)
			reported := rd.WRU()
			nextCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
			defer cancel()
			_, err = ic.SendRequest(nextCtx, "store1", next, time.Second)
			require.InDelta(t, expected, reported, 1e-12)
			require.Equal(t, expected+nextWRU <= 7, err == nil)
		})
	}
}

func TestAuditPrewriteIncompleteSplitSettlement(t *testing.T) {
	for _, limit := range []uint64{7, 100} {
		t.Run(fmt.Sprintf("cap-%d", limit), func(t *testing.T) {
			ctx, ctrl, rd := setupAuditCappedRC(t, limit)
			first := makeAuditPrewriteReq("a", 3)
			expected := calcAuditPrewriteBaseline(ctrl, first).WRU
			s := &auditCountedPrewriteSink{}
			ic := NewInterceptedClient(s)
			fb := prechargeAuditDirectPrewrite(t, ctx, 3, true)
			_, err := ic.SendRequest(fb, "store1", first, time.Second)
			require.NoError(t, err)
			nextCtx, cancel := context.WithTimeout(fb, 25*time.Millisecond)
			defer cancel()
			_, err = ic.SendRequest(nextCtx, "store1", makeAuditPrewriteReq("z", 3), time.Second)
			if limit == 7 {
				require.Error(t, err)
				require.Equal(t, 1, s.n)
			} else {
				require.NoError(t, err)
				require.Equal(t, 2, s.n)
			}
			wanted := expected * float64(s.n)
			require.InDelta(t, wanted, rd.WRU(), 1e-12)
		})
	}
}


type auditCustomReadCostProvider struct {
	auditCappedGroupProvider
	readCost float64
}

func (p auditCustomReadCostProvider) Get(context.Context, []byte, ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	cfg := fmt.Sprintf(`{"request-unit":{"read-cost-per-byte":%g}}`, p.readCost)
	return &meta_storagepb.GetResponse{Kvs: []*meta_storagepb.KeyValue{{Value: []byte(cfg)}}}, nil
}

func TestAuditPrewriteExpansionInsufficientBudgetAbortsAndRefunds(t *testing.T) {
	ctx, ctrl, rd := setupAuditCappedRC(t, 3)
	fb := prechargeAuditDirectPrewrite(t, ctx, 1, false)
	defer CloseSkipOnceRequestWaitRC(fb)
	limited, cancel := context.WithTimeout(fb, 25*time.Millisecond)
	defer cancel()
	sink := &auditCountedPrewriteSink{}
	req := makeAuditPrewriteReq("a", 3)
	_, err := NewInterceptedClient(sink).SendRequest(limited, "store1", req, time.Second)
	require.Error(t, err)
	require.Equal(t, 0, sink.n, "insufficient quota on 1->3 expansion must not send physical write")
	require.InDelta(t, 0.0, rd.WRU(), 1e-12)

	// Pre-reserved 1-replica tokens (1.7029) must have been refunded back to the
	// cap=3 bucket so a subsequent 1-replica write (1.7029 <= 3) succeeds immediately.
	nextReq := makeAuditPrewriteReq("b", 1)
	nextCtx, nextCancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer nextCancel()
	_, nextErr := NewInterceptedClient(sink).SendRequest(nextCtx, "store1", nextReq, time.Second)
	require.NoError(t, nextErr)
	require.Equal(t, 1, sink.n)
	require.InDelta(t, calcAuditPrewriteBaseline(ctrl, nextReq).WRU, rd.WRU(), 1e-12)
}

func TestAuditPrewriteExpansionZeroReadPenalty(t *testing.T) {
	for _, n := range []int64{1, 3} {
		t.Run(fmt.Sprintf("%d-to-3", n), func(t *testing.T) {
			ctx, _, _ := setupAuditCappedRC(t, 100)
			fb := prechargeAuditDirectPrewrite(t, ctx, n, false)
			defer CloseSkipOnceRequestWaitRC(fb)
			ic := NewInterceptedClient(&auditCountedPrewriteSink{})
			_, err := ic.SendRequest(fb, "store1", makeAuditPrewriteReq("a", 3), time.Second)
			require.NoError(t, err)
			next := makeAuditPrewriteReq("b", 3)
			_, err = ic.SendRequest(ctx, "store1", next, time.Second)
			require.NoError(t, err)
			penalty := next.GetResourceControlContext().GetPenalty()
			require.Zero(t, penalty.GetReadBytes())
			require.Zero(t, penalty.GetRRU())
			require.Zero(t, penalty.GetKvReadRpcCount())
		})
	}
}

func TestAuditPrewriteCustomReadBytesCostAdmission(t *testing.T) {
	cases := []struct {
		cost float64
		from int64
		to   int64
	}{
		{cost: 1.0 / 65536.0, from: 1, to: 3},
		{cost: 1.0 / 65536.0, from: 3, to: 1},
		{cost: 0, from: 1, to: 3},
		{cost: 0, from: 3, to: 1},
		{cost: 1, from: 1, to: 3},
		{cost: 1, from: 3, to: 1},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("cost-%g-%d-to-%d", tc.cost, tc.from, tc.to), func(t *testing.T) {
			ctx, _, rd := setupAuditCappedRC(t, 7)
			ctrl, err := resourceControlClient.NewResourceGroupController(
				ctx, 1, auditCustomReadCostProvider{auditCappedGroupProvider{cap: 7}, tc.cost}, nil, 0,
			)
			require.NoError(t, err)
			require.Equal(t, tc.cost, float64(ctrl.GetConfig().ReadBytesCost))
			var r resourceControlClient.ResourceGroupKVInterceptor = ctrl
			ResourceControlInterceptor.Store(&r)

			fb := prechargeAuditDirectPrewrite(t, ctx, tc.from, false)
			first := makeAuditPrewriteReq("a", tc.to)
			wanted := calcAuditPrewriteBaseline(ctrl, first).WRU
			_, err = NewInterceptedClient(&auditCountedPrewriteSink{}).SendRequest(fb, "store1", first, time.Second)
			require.NoError(t, err)
			CloseSkipOnceRequestWaitRC(fb)
			require.InDelta(t, wanted, rd.WRU(), 1e-12)

			next := resourcecontrol.NewRequestInfo(512, 1, 1, false)
			if tc.from == 3 {
				next = resourcecontrol.NewRequestInfo(512, 1, 2, false)
			}
			var expected rmpb.Consumption
			expected.WRU = wanted
			calc := resourceControlClient.KVCalculator{RUConfig: ctrl.GetConfig()}
			calc.BeforeKVRequest(&expected, next)
			limited, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
			defer cancel()
			_, _, _, _, err = ctrl.OnRequestWait(limited, "default", next)
			require.Equal(t, expected.WRU <= 7, err == nil)
		})
	}
}

type directRefundProbeController struct {
	*resourceControlClient.ResourceGroupsController
	mu          sync.Mutex
	refundCalls int
	refundedRU  float64
	onRespCalls int
}

func (d *directRefundProbeController) RefundTokens(_ string, tokens float64) {
	d.mu.Lock()
	d.refundCalls++
	d.refundedRU += tokens
	d.mu.Unlock()
}

func (d *directRefundProbeController) OnResponse(
	group string, req resourceControlClient.RequestInfo, resp resourceControlClient.ResponseInfo,
) (*rmpb.Consumption, error) {
	d.mu.Lock()
	d.onRespCalls++
	d.mu.Unlock()
	return d.ResourceGroupsController.OnResponse(group, req, resp)
}

func TestAuditDirectTokenAdjusterBypass(t *testing.T) {
	ctx, _, rd := setupAuditCappedRC(t, 100)
	baseCtrl, err := resourceControlClient.NewResourceGroupController(
		ctx, 1, auditCustomReadCostProvider{auditCappedGroupProvider{cap: 100}, 0}, nil, 0,
	)
	require.NoError(t, err)
	wrapped := &directRefundProbeController{ResourceGroupsController: baseCtrl}
	var r resourceControlClient.ResourceGroupKVInterceptor = wrapped
	ResourceControlInterceptor.Store(&r)

	fb := prechargeAuditDirectPrewrite(t, ctx, 3, false)
	first := makeAuditPrewriteReq("a", 1)
	wanted := calcAuditPrewriteBaseline(baseCtrl, first).WRU
	precharged := calcAuditPrewriteBaseline(baseCtrl, makeAuditPrewriteReq("a", 3)).WRU
	_, err = NewInterceptedClient(&auditCountedPrewriteSink{}).SendRequest(fb, "store1", first, time.Second)
	require.NoError(t, err)
	CloseSkipOnceRequestWaitRC(fb)

	wrapped.mu.Lock()
	defer wrapped.mu.Unlock()
	require.Equal(t, 1, wrapped.refundCalls)
	require.Equal(t, 0, wrapped.onRespCalls, "DirectTokenAdjuster must bypass OnResponse read settlement")
	require.InDelta(t, precharged-wanted, wrapped.refundedRU, 1e-12)
	require.InDelta(t, wanted, rd.WRU(), 1e-12)
}


type auditJSONConfigProvider struct {
	auditCappedGroupProvider
	jsonCfg string
}

func (p auditJSONConfigProvider) Get(context.Context, []byte, ...opt.MetaStorageOption) (*meta_storagepb.GetResponse, error) {
	return &meta_storagepb.GetResponse{Kvs: []*meta_storagepb.KeyValue{{Value: []byte(p.jsonCfg)}}}, nil
}

func TestAuditR6FSplitExpansionExactDecomposition(t *testing.T) {
	// Covers:
	// - even netW (990 B under cap=8 rejected, 1331 B under cap=9 admitted, 990 B under cap=20 exact)
	// - odd netW 2-step exact admission (991 B, preW=994, 1->3: dR=2, netW=1979 -> 2nd step rollback under cap=8, exact admission under cap=9)
	// - netW < 0 fallback to full Shard-1 OnRequestWait (actualW=3, preW=2000, 1->3: netW=-1991 < 0, tokenDiff=+1.455664 > 0)
	cases := []struct {
		name  string
		size  int
		preW  int64
		limit uint64
	}{
		{name: "even-990-cap8-reject", size: 990, preW: 994, limit: 8},
		{name: "even-1331-cap9-admit", size: 1331, preW: 1335, limit: 9},
		{name: "even-990-cap20-exact", size: 990, preW: 994, limit: 20},
		{name: "odd-991-cap8-step2-rollback", size: 991, preW: 994, limit: 8},
		{name: "odd-991-cap9-two-step-exact", size: 991, preW: 994, limit: 9},
		{name: "negNetW-3-from-2000-cap5-reject", size: 3, preW: 2000, limit: 5},
		{name: "negNetW-3-from-2000-cap6-admit", size: 3, preW: 2000, limit: 6},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, ctrl, rd := setupAuditCappedRC(t, tc.limit)
			first := makeAuditPrewriteReq("a", 3)
			val := make([]byte, tc.size-2)
			first.Prewrite().Mutations[0].Value = val

			d := &LocalDirectPrewriteReq{
				PeerStoreID:       1,
				ResourceGroupName: "default",
				PrimaryLock:       []byte("a"),
				StartVersion:      22,
				MutationsLen:      2,
			}
			d.Mutations[0] = LocalDirectPrewriteMutation{Key: []byte("a"), Value: val}
			d.Mutations[1] = LocalDirectPrewriteMutation{Key: []byte("z"), Value: []byte("xyz")}
			var state LocalDirectGetRCState
			require.NoError(t, BeginLocalDirectPrewriteRC(ctx, d, tc.preW, 1, uint64(tc.preW+40), kv.AccessLocalZone, &state))
			fb := WithSkipOnceRequestWaitRC(ctx, state.FallbackRC())

			limited, cancel := context.WithTimeout(fb, 25*time.Millisecond)
			defer cancel()
			sink := &auditCountedPrewriteSink{}
			expected := calcAuditPrewriteBaseline(ctrl, first)
			wantAdmit := expected.WRU <= float64(tc.limit)

			_, err := NewInterceptedClient(sink).SendRequest(limited, "store1", first, time.Second)
			CloseSkipOnceRequestWaitRC(fb)
			require.Equal(t, wantAdmit, err == nil)

			if !wantAdmit {
				require.Equal(t, 0, sink.n)
				require.InDelta(t, 0.0, rd.WRU(), 1e-12)
				// Verify full rollback/refund of pre-reserved + step-1 tokens:
				// a write costing <= limit - 0.5 RU must be admitted immediately.
				probe := makeAuditPrewriteReq("b", 2)
				probeCtx, probeCancel := context.WithTimeout(ctx, 25*time.Millisecond)
				defer probeCancel()
				_, probeErr := NewInterceptedClient(sink).SendRequest(probeCtx, "store1", probe, time.Second)
				require.NoError(t, probeErr)
				pen := probe.GetResourceControlContext().GetPenalty()
				require.Zero(t, pen.GetKvReadRpcCount())
				return
			}

			require.Equal(t, 1, sink.n)
			require.InDelta(t, expected.WRU, rd.WRU(), 1e-12)
		})
	}
}

func TestAuditR6FRefundZeroReadPenaltyAndZeroCPUNoOverRefund(t *testing.T) {
	for _, p := range []struct {
		kind    string
		cfg     string
		canUse  bool
	}{
		{"default", "{}", true},
		{"unit", `{"request-unit":{"read-cost-per-byte":1}}`, true},
		{"zeroCPU", `{"request-unit":{"read-cost-per-byte":1,"read-cpu-ms-cost":0}}`, false},
		{"free", `{"request-unit":{"read-cost-per-byte":0}}`, false},
	} {
		t.Run("canUse-"+p.kind, func(t *testing.T) {
			ctx, _, _ := setupAuditCappedRC(t, 7)
			ctrl, err := resourceControlClient.NewResourceGroupController(
				ctx, 1, auditJSONConfigProvider{auditCappedGroupProvider{cap: 7}, p.cfg}, nil, 0,
			)
			require.NoError(t, err)
			var r resourceControlClient.ResourceGroupKVInterceptor = ctrl
			ResourceControlInterceptor.Store(&r)
			require.Equal(t, p.canUse, CanUseLocalDirectPrewriteRC(ctx, "default", ""))

			// Wrapping with DirectTokenAdjuster always enables exact precharge refund.
			wrapped := &directRefundProbeController{ResourceGroupsController: ctrl}
			var rw resourceControlClient.ResourceGroupKVInterceptor = wrapped
			ResourceControlInterceptor.Store(&rw)
			require.True(t, CanUseLocalDirectPrewriteRC(ctx, "default", ""))
		})

		for _, path := range []string{"shrink", "abort", "throttle", "unused", "directEnd", "directEscrowThenEnd"} {
			t.Run(p.kind+"-"+path, func(t *testing.T) {
				capLimit := uint64(7)
				pre := int64(3)
				if path == "throttle" {
					capLimit = 3
					pre = 1
				}
				if path == "directEnd" || path == "directEscrowThenEnd" {
					pre = 1
				}
				ctx, _, rd := setupAuditCappedRC(t, capLimit)
				ctrl, err := resourceControlClient.NewResourceGroupController(
					ctx, 1, auditJSONConfigProvider{auditCappedGroupProvider{cap: capLimit}, p.cfg}, nil, 0,
				)
				require.NoError(t, err)
				var r resourceControlClient.ResourceGroupKVInterceptor = ctrl
				ResourceControlInterceptor.Store(&r)

				d := &LocalDirectPrewriteReq{
					PeerStoreID:       1,
					ResourceGroupName: "default",
					PrimaryLock:       []byte("a"),
					StartVersion:      22,
					MutationsLen:      1,
				}
				d.Mutations[0] = LocalDirectPrewriteMutation{Key: []byte("a"), Value: []byte("x")}
				var state LocalDirectGetRCState
				require.NoError(t, BeginLocalDirectPrewriteRC(ctx, d, 3, pre, 40, kv.AccessLocalZone, &state))
				sink := &auditCountedPrewriteSink{}
				ic := NewInterceptedClient(sink)
				var expectedStmt float64
				switch path {
				case "abort":
					AbortLocalDirectPrewriteRC(&state)
					AbortLocalDirectPrewriteRC(&state)
				case "directEnd", "directEscrowThenEnd":
					expectedStmt = calcAuditPrewriteBaseline(ctrl, makeAuditPrewriteReq("a", pre)).WRU
					if path == "directEscrowThenEnd" {
						CommitLocalDirectPrewriteEscrow(&state)
					}
					require.NoError(t, EndLocalDirectPrewriteRC(ctx, &state, &LocalDirectPrewriteResp{OnePcCommitTS: 30}))
				default:
					fb := WithSkipOnceRequestWaitRC(ctx, state.FallbackRC())
					if path != "unused" {
						limited, cancel := context.WithTimeout(fb, 25*time.Millisecond)
						defer cancel()
						if path == "shrink" {
							s1 := makeAuditPrewriteReq("a", 1)
							expectedStmt = calcAuditPrewriteBaseline(ctrl, s1).WRU
							_, err = ic.SendRequest(limited, "store1", s1, time.Second)
							require.NoError(t, err)
						} else {
							_, err = ic.SendRequest(limited, "store1", makeAuditPrewriteReq("a", 3), time.Second)
							require.Error(t, err)
						}
					}
					CloseSkipOnceRequestWaitRC(fb)
				}
				require.InDelta(t, expectedStmt, rd.WRU(), 1e-12)

				next := makeAuditPrewriteReq("b", 1)
				if path == "abort" || path == "unused" {
					next = makeAuditPrewriteReq("b", 3)
				}
				if path == "directEnd" || path == "directEscrowThenEnd" {
					next = makeAuditPrewriteReq("b", 3)
				}
				if path == "shrink" && p.kind == "zeroCPU" {
					next = makeAuditPrewriteReq("b", 3)
					next.Prewrite().Mutations[0].Value = make([]byte, 150)
				}
				target := expectedStmt + calcAuditPrewriteBaseline(ctrl, next).WRU
				limited, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
				defer cancel()
				_, err = ic.SendRequest(limited, "store1", next, time.Second)
				require.Equal(t, target <= float64(capLimit), err == nil)
				if err == nil {
					pen := next.GetResourceControlContext().GetPenalty()
					require.Zero(t, pen.GetKvReadRpcCount())
					require.Zero(t, pen.GetRRU())
					require.Zero(t, pen.GetTotalCpuTimeMs())
					require.Zero(t, pen.GetReadBytes())
				}
			})
		}
		if p.kind == "zeroCPU" {
			t.Run("zeroCPU-directRefundFloorNeverOverRefunds", func(t *testing.T) {
				ctx, _, _ := setupAuditCappedRC(t, 7)
				ctrl, err := resourceControlClient.NewResourceGroupController(
					ctx, 1, auditJSONConfigProvider{auditCappedGroupProvider{cap: 7}, p.cfg}, nil, 0,
				)
				require.NoError(t, err)
				ic := NewInterceptedClient(&auditCountedPrewriteSink{})
				var r resourceControlClient.ResourceGroupKVInterceptor = ctrl
				ResourceControlInterceptor.Store(&r)
				first := makeAuditPrewriteReq("a", 3) // 5.1087890625 WRU
				_, err = ic.SendRequest(ctx, "store1", first, time.Second)
				require.NoError(t, err)
				// Direct refund of 3.405859375 under ReadBytesCost=1, CPUMsCost=0 floors to 3.0
				// (leaving 2.1087890625 spent, 4.8912109375 remaining — never over-refunding to 4.0!).
				refundPDLimiterTokens(ctrl, "default", 1, ctrl.GetConfig(), 3.405859375)
				overBudget := makeAuditPrewriteReq("b", 3) // 5.1087890625 > 4.8912109375
				limited, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
				defer cancel()
				_, err = ic.SendRequest(limited, "store1", overBudget, time.Second)
				require.Error(t, err, "floor refund must never credit unreserved tokens")
			})
		}
	}
}
