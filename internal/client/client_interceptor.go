// Copyright 2021 TiKV Authors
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
	"bytes"
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/tikv/client-go/v2/internal/logutil"
	"github.com/tikv/client-go/v2/internal/resourcecontrol"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/tikvrpc/interceptor"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
	resourceControlClient "github.com/tikv/pd/client/resource_group/controller"
	"go.uber.org/zap"
)

func init() {
	ResourceControlSwitch.Store(false)
}

var _ Client = interceptedClient{}

type interceptedClient struct {
	Client
}

// NewInterceptedClient creates a Client which can execute interceptor.
func NewInterceptedClient(client Client) Client {
	return interceptedClient{client}
}

// DirectLocalStore delegates to the wrapped client when it exposes an
// in-process LocalStore. Custom/mock Client wrappers return nil.
func (r interceptedClient) DirectLocalStore() LocalStore {
	if provider, ok := r.Client.(interface{ DirectLocalStore() LocalStore }); ok {
		return provider.DirectLocalStore()
	}
	return nil
}

// SampleLocalHealthFeedback delegates direct local health-feedback sampling
// through the wrapped client chain without global map lookup or reflection.
func (r interceptedClient) SampleLocalHealthFeedback(store LocalStore, cmd tikvrpc.CmdType) {
	MaybeSampleLocalHealthFeedback(r.Client, store, cmd)
}

func (r interceptedClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (resp *tikvrpc.Response, err error) {
	var (
		ruDetails             *util.RUDetails
		extraCrossAZRespBytes uint64
	)

	resourceGroupName, resourceControlInterceptor, reqInfo := getResourceControlInfo(ctx, req)
	if resourceControlInterceptor != nil {
		var (
			skipPenalty   *rmpb.Consumption
			skipPriority  uint64
			skippedAll    bool
			deltaReqInfos []*resourcecontrol.RequestInfo
			directDelta   *directSettlement
			commitRC      func()
			failRC        func(extraCons *rmpb.Consumption)
		)
		skipPenalty, skipPriority, skippedAll, deltaReqInfos, extraCrossAZRespBytes, directDelta, commitRC, failRC = consumeRequestWaitRC(ctx, req, reqInfo, resourceControlInterceptor)
		if !skippedAll {
			consumption, penalty, waitDuration, priority, err := runRequestWaitSteps(ctx, resourceControlInterceptor, resourceGroupName, reqInfo, deltaReqInfos, failRC)
			if err != nil {
				return nil, err
			}
			if commitRC != nil {
				commitRC()
			}
			rcCtx := req.GetResourceControlContext()
			rcCtx.Penalty = mergeConsumptionPenalty(skipPenalty, penalty)
			// override request priority with resource group priority if it's not set.
			// Get the priority at tikv side has some performance issue, so we pass it
			// at client side. See: https://github.com/tikv/tikv/issues/15994 for more details.
			if rcCtx.OverridePriority == 0 {
				if priority != 0 {
					rcCtx.OverridePriority = uint64(priority)
				} else if skipPriority != 0 {
					rcCtx.OverridePriority = skipPriority
				}
			}

			if val := ctx.Value(util.RUDetailsCtxKey); val != nil {
				ruDetails = val.(*util.RUDetails)
				ruDetails.Update(consumption, waitDuration)
			}
			reportDirectConsumptionDelta(resourceControlInterceptor, resourceGroupName, ruDetails, directDelta)
		} else {
			rcCtx := req.GetResourceControlContext()
			rcCtx.Penalty = skipPenalty
			if rcCtx.OverridePriority == 0 && skipPriority != 0 {
				rcCtx.OverridePriority = skipPriority
			}
			if val := ctx.Value(util.RUDetailsCtxKey); val != nil {
				ruDetails = val.(*util.RUDetails)
			}
			reportDirectConsumptionDelta(resourceControlInterceptor, resourceGroupName, ruDetails, directDelta)
		}
	}

	if ctxInterceptor := interceptor.GetRPCInterceptorFromCtx(ctx); ctxInterceptor == nil {
		resp, err = r.Client.SendRequest(ctx, addr, req, timeout)
	} else {
		resp, err = ctxInterceptor.Wrap(func(target string, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			return r.Client.SendRequest(ctx, target, req, timeout)
		})(addr, req)
	}

	if resourceControlInterceptor != nil {
		if resp != nil {
			respReqInfo := reqInfo
			respInfo := resourcecontrol.MakeResponseInfo(resp)
			if extraCrossAZRespBytes > 0 {
				keepBaseRespSize := reqInfo != nil && reqInfo.AccessLocationType() == resourceControlClient.AccessCrossZone
				respReqInfo = resourcecontrol.CloneRequestInfoForCrossAZResponse(reqInfo, extraCrossAZRespBytes)
				respInfo = resourcecontrol.WithExtraCrossAZResponseSize(respInfo, extraCrossAZRespBytes, keepBaseRespSize)
			}
			consumption, waitDuration, waitErr := resourceControlInterceptor.OnResponseWait(ctx, resourceGroupName, respReqInfo, respInfo)
			if waitErr != nil {
				return nil, waitErr
			}
			if ruDetails != nil {
				ruDetails.Update(consumption, waitDuration)
			}
		} else if extraCrossAZRespBytes > 0 && reqInfo != nil {
			settleReq, settleResp := resourcecontrol.MakeCrossAZRequestOnlySettlement(reqInfo, extraCrossAZRespBytes)
			if consumption, waitDuration, waitErr := resourceControlInterceptor.OnResponseWait(ctx, resourceGroupName, settleReq, settleResp); waitErr == nil && ruDetails != nil {
				ruDetails.Update(consumption, waitDuration)
			}
		}
	}

	return resp, err
}

func (r interceptedClient) SendRequestAsync(ctx context.Context, addr string, req *tikvrpc.Request, cb async.Callback[*tikvrpc.Response]) {
	// since all async requests processed by one runloop share the same resource group, if the quota is exceeded, all
	// requests/responses shall wait for the tokens, thus it's ok to call OnRequestWait/OnResponseWait synchronously.
	resourceGroupName, resourceControlInterceptor, reqInfo := getResourceControlInfo(ctx, req)
	if resourceControlInterceptor != nil {
		var (
			ruDetails             *util.RUDetails
			extraCrossAZRespBytes uint64
			skipPenalty           *rmpb.Consumption
			skipPriority          uint64
			skippedAll            bool
			deltaReqInfos         []*resourcecontrol.RequestInfo
			directDelta           *directSettlement
			commitRC              func()
			failRC                func(extraCons *rmpb.Consumption)
		)
		skipPenalty, skipPriority, skippedAll, deltaReqInfos, extraCrossAZRespBytes, directDelta, commitRC, failRC = consumeRequestWaitRC(ctx, req, reqInfo, resourceControlInterceptor)
		if !skippedAll {
			consumption, penalty, waitDuration, priority, err := runRequestWaitSteps(ctx, resourceControlInterceptor, resourceGroupName, reqInfo, deltaReqInfos, failRC)
			if err != nil {
				cb.Invoke(nil, err)
				return
			}
			if commitRC != nil {
				commitRC()
			}
			rcCtx := req.GetResourceControlContext()
			rcCtx.Penalty = mergeConsumptionPenalty(skipPenalty, penalty)
			// override request priority with resource group priority if it's not set.
			// Get the priority at tikv side has some performance issue, so we pass it
			// at client side. See: https://github.com/tikv/tikv/issues/15994 for more details.
			if rcCtx.OverridePriority == 0 {
				if priority != 0 {
					rcCtx.OverridePriority = uint64(priority)
				} else if skipPriority != 0 {
					rcCtx.OverridePriority = skipPriority
				}
			}
			if val := ctx.Value(util.RUDetailsCtxKey); val != nil {
				ruDetails = val.(*util.RUDetails)
				ruDetails.Update(consumption, waitDuration)
			}
			reportDirectConsumptionDelta(resourceControlInterceptor, resourceGroupName, ruDetails, directDelta)
		} else {
			rcCtx := req.GetResourceControlContext()
			rcCtx.Penalty = skipPenalty
			if rcCtx.OverridePriority == 0 && skipPriority != 0 {
				rcCtx.OverridePriority = skipPriority
			}
			if val := ctx.Value(util.RUDetailsCtxKey); val != nil {
				ruDetails = val.(*util.RUDetails)
			}
			reportDirectConsumptionDelta(resourceControlInterceptor, resourceGroupName, ruDetails, directDelta)
		}

		cb.Inject(func(resp *tikvrpc.Response, err error) (*tikvrpc.Response, error) {
			if ctxInterceptor := interceptor.GetRPCInterceptorFromCtx(ctx); ctxInterceptor != nil {
				// TODO(zyguan): In async API, the interceptor is only triggered upon receiving the response. Maybe
				// support AsyncRPCInterceptor later.
				getResp := func(target string, req *tikvrpc.Request) (*tikvrpc.Response, error) {
					return resp, err
				}
				resp, err = ctxInterceptor.Wrap(getResp)(addr, req)
			}
			if resp != nil {
				respReqInfo := reqInfo
				respInfo := resourcecontrol.MakeResponseInfo(resp)
				if extraCrossAZRespBytes > 0 {
					keepBaseRespSize := reqInfo != nil && reqInfo.AccessLocationType() == resourceControlClient.AccessCrossZone
					respReqInfo = resourcecontrol.CloneRequestInfoForCrossAZResponse(reqInfo, extraCrossAZRespBytes)
					respInfo = resourcecontrol.WithExtraCrossAZResponseSize(respInfo, extraCrossAZRespBytes, keepBaseRespSize)
				}
				consumption, waitDuration, waitErr := resourceControlInterceptor.OnResponseWait(ctx, resourceGroupName, respReqInfo, respInfo)
				if waitErr != nil {
					return nil, waitErr
				}
				if ruDetails != nil {
					ruDetails.Update(consumption, waitDuration)
				}
			} else if extraCrossAZRespBytes > 0 && reqInfo != nil {
				settleReq, settleResp := resourcecontrol.MakeCrossAZRequestOnlySettlement(reqInfo, extraCrossAZRespBytes)
				if consumption, waitDuration, waitErr := resourceControlInterceptor.OnResponseWait(ctx, resourceGroupName, settleReq, settleResp); waitErr == nil && ruDetails != nil {
					ruDetails.Update(consumption, waitDuration)
				}
			}
			return resp, err
		})
	}

	r.Client.SendRequestAsync(ctx, addr, req, cb)
}

var (
	// ResourceControlSwitch is used to control whether to enable the resource control.
	ResourceControlSwitch atomic.Value
	// ResourceControlInterceptor is used to build the resource control interceptor.
	ResourceControlInterceptor atomic.Pointer[resourceControlClient.ResourceGroupKVInterceptor]
)

func getResourceControlInfo(ctx context.Context, req *tikvrpc.Request) (
	string,
	resourceControlClient.ResourceGroupKVInterceptor,
	*resourcecontrol.RequestInfo,
) {
	resourceGroupName := req.GetResourceControlContext().GetResourceGroupName()
	if len(resourceGroupName) == 0 {
		return "", nil, nil
	}
	if !ResourceControlSwitch.Load().(bool) {
		return "", nil, nil
	}
	rcInterceptor := ResourceControlInterceptor.Load()
	if rcInterceptor == nil {
		return "", nil, nil
	}
	// If the resource group has background jobs, we should not record consumption and wait for it.
	// Background jobs will record and report in tikv side.
	resourceControlInterceptor := *rcInterceptor
	if resourceControlInterceptor.IsBackgroundRequest(ctx, resourceGroupName, req.RequestSource) {
		return "", nil, nil
	}
	reqInfo := resourcecontrol.MakeRequestInfo(req)
	if reqInfo.Bypass() {
		return "", nil, nil
	}
	return resourceGroupName, resourceControlInterceptor, reqInfo
}

// GetResourceControlInfo applies the normal resource-control selection policy to req.
func GetResourceControlInfo(ctx context.Context, req *tikvrpc.Request) (
	string,
	resourceControlClient.ResourceGroupKVInterceptor,
	*resourcecontrol.RequestInfo,
) {
	return getResourceControlInfo(ctx, req)
}

type skipOnceRequestWaitRCKey struct{}

func mergeConsumptionPenalty(a, b *rmpb.Consumption) *rmpb.Consumption {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return &rmpb.Consumption{
		RRU:                      a.RRU + b.RRU,
		WRU:                      a.WRU + b.WRU,
		ReadBytes:                a.ReadBytes + b.ReadBytes,
		WriteBytes:               a.WriteBytes + b.WriteBytes,
		TotalCpuTimeMs:           a.TotalCpuTimeMs + b.TotalCpuTimeMs,
		SqlLayerCpuTimeMs:        a.SqlLayerCpuTimeMs + b.SqlLayerCpuTimeMs,
		KvReadRpcCount:           a.KvReadRpcCount + b.KvReadRpcCount,
		KvWriteRpcCount:          a.KvWriteRpcCount + b.KvWriteRpcCount,
		ReadCrossAzTrafficBytes:  a.ReadCrossAzTrafficBytes + b.ReadCrossAzTrafficBytes,
		WriteCrossAzTrafficBytes: a.WriteCrossAzTrafficBytes + b.WriteCrossAzTrafficBytes,
		TikvRUV2:                 a.TikvRUV2 + b.TikvRUV2,
		TidbRUV2:                 a.TidbRUV2 + b.TidbRUV2,
		TiflashRUV2:              a.TiflashRUV2 + b.TiflashRUV2,
	}
}

type skipOnceRequestWaitRC struct {
	mu                    sync.Mutex
	penaltySent           atomic.Bool
	penalty               *rmpb.Consumption
	priority              uint64
	expectedCmd           tikvrpc.CmdType
	expectedGroup         string
	startVersion          uint64
	hasStartVersion       bool
	hasGetKey             bool
	getKey                []byte
	getConsumed           bool
	baseRPCConsumed       bool
	reqSizeCreditConsumed bool
	mutationsLen          int
	mutationKeys          [4][]byte
	mutationCredits       [4]int64
	hasMutationCredits    bool
	consumedMask          uint8
	maxKeys               int
	seenKeys              [][]byte
	// Placement the precharge was computed for; a fallback sent elsewhere is
	// reconciled cumulatively across physical fallback RPCs and never carries its penalty.
	hasPlacement     bool
	chargedStore     uint64
	chargedReplicas  int64
	chargedReqSize   uint64
	chargedAccess    resourceControlClient.AccessLocationType
	prechargedBytes  int64
	paidBaseReplicas int64
	wruInitialized   bool
	paidBytes        float64
	paidWRU          float64
	paidCrossAZ      int64
	wantBytes        float64
	wantWRU          float64
	wantCrossAZ      int64

	// Escrow state when precharging against PD's ResourceGroupsController:
	// precharged consumption is held out of gc.mu.consumption until either the
	// local direct 1PC commits or each physical fallback shard is admitted, and
	// the pre-reserved token-bucket deduction is reconciled against actual
	// admitted fallback shards.
	escrowed            bool
	escrowedInterceptor resourceControlClient.ResourceGroupKVInterceptor
	tokenReservation    *escrowedTokenState
}

func runRequestWaitSteps(
	ctx context.Context,
	rc resourceControlClient.ResourceGroupKVInterceptor,
	resourceGroupName string,
	baseReqInfo *resourcecontrol.RequestInfo,
	deltaReqInfos []*resourcecontrol.RequestInfo,
	failRC func(extraCons *rmpb.Consumption),
) (
	consumption *rmpb.Consumption,
	penalty *rmpb.Consumption,
	waitDuration time.Duration,
	priority uint32,
	err error,
) {
	if len(deltaReqInfos) == 0 {
		c1, p1, w1, prio1, err1 := rc.OnRequestWait(ctx, resourceGroupName, baseReqInfo)
		if err1 != nil {
			if failRC != nil {
				failRC(nil)
			}
			return nil, nil, w1, 0, err1
		}
		return c1, p1, w1, prio1, nil
	}
	var accCons *rmpb.Consumption
	for _, stepInfo := range deltaReqInfos {
		cStep, pStep, wStep, prioStep, stepErr := rc.OnRequestWait(ctx, resourceGroupName, stepInfo)
		waitDuration += wStep
		if stepErr != nil {
			if failRC != nil {
				failRC(accCons)
			}
			return nil, nil, waitDuration, 0, stepErr
		}
		accCons = mergeConsumptionPenalty(accCons, cStep)
		penalty = mergeConsumptionPenalty(penalty, pStep)
		if priority == 0 && prioStep != 0 {
			priority = prioStep
		}
	}
	return accCons, penalty, waitDuration, priority, nil
}

type directConsumptionReporter interface {
	ReportConsumption(resourceGroupName string, consumption *rmpb.Consumption)
}

// DirectTokenAdjuster is an optional extension interface that resource-group
// controllers may implement to refund unused pre-reserved RU tokens directly to
// the group's token bucket without routing through read-response settlement.
//
// Upstream github.com/tikv/pd/client@afa43111d149 does not yet expose direct
// token refund on ResourceGroupsController (nor separate pending-wait token
// acquisition from pre-wait consumption accumulation); when DirectTokenAdjuster
// is not implemented, refundPDLimiterTokens falls back to PD's paging-read
// overestimate refund path when ReadBytesCost > 0, and CanUseLocalDirectPrewriteRC
// declines precharged local direct prewrite when ReadBytesCost <= 0 or when
// coarse ReadBytesCost lacks CPUMsCost compensation.
type DirectTokenAdjuster interface {
	RefundTokens(resourceGroupName string, tokens float64)
}

type pdTokenController interface {
	directConsumptionReporter
	GetResourceGroupRuntimeState(resourceGroupName string) (resourceControlClient.ResourceGroupRuntimeState, bool)
}

// CanUseLocalDirectPrewriteRC reports whether the active resource-control
// configuration can accurately settle or roll back a precharged local direct
// 1PC prewrite (including pre-submit aborts, replica shrinks, and throttled
// expansions). When false, transaction commit declines the precharged direct
// path and executes standard RPC prewrite admission directly.
func canUseLocalDirectPrewriteRCForInterceptor(rc resourceControlClient.ResourceGroupKVInterceptor) bool {
	if rc == nil {
		return true
	}
	if _, ok := rc.(DirectTokenAdjuster); ok {
		return true
	}
	if _, ok := rc.(pdTokenController); !ok {
		return true
	}
	cfg := resolveRUConfig(rc)
	readBytesCost := float64(cfg.ReadBytesCost)
	if readBytesCost <= 0 {
		return false
	}
	if float64(cfg.CPUMsCost) <= 0 && readBytesCost > 1e-7 {
		return false
	}
	return true
}

func CanUseLocalDirectPrewriteRC(ctx context.Context, groupName, requestSource string) bool {
	if len(groupName) == 0 {
		return true
	}
	sw, _ := ResourceControlSwitch.Load().(bool)
	if !sw {
		return true
	}
	rcInterceptor := ResourceControlInterceptor.Load()
	if rcInterceptor == nil {
		return true
	}
	rc := *rcInterceptor
	if rc == nil || rc.IsBackgroundRequest(ctx, groupName, requestSource) {
		return true
	}
	return canUseLocalDirectPrewriteRCForInterceptor(rc)
}

type escrowedTokenState struct {
	mu      sync.Mutex
	settled bool
	rc      resourceControlClient.ResourceGroupKVInterceptor
	group   string
	storeID uint64
	tokens  float64
}

func (e *escrowedTokenState) peek(rcInterceptor resourceControlClient.ResourceGroupKVInterceptor) (float64, bool) {
	if e == nil {
		return 0, false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.settled || (e.rc != nil && rcInterceptor != nil && e.rc != rcInterceptor) {
		return 0, false
	}
	return e.tokens, true
}

func (e *escrowedTokenState) take(rcInterceptor resourceControlClient.ResourceGroupKVInterceptor) (float64, bool) {
	if e == nil {
		return 0, false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.settled || (e.rc != nil && rcInterceptor != nil && e.rc != rcInterceptor) {
		return 0, false
	}
	e.settled = true
	tokens := e.tokens
	e.tokens = 0
	return tokens, true
}

func (e *escrowedTokenState) refundUnused() {
	e.refundUnusedWithExtra(0)
}

func (e *escrowedTokenState) refundUnusedWithExtra(extraTokens float64) {
	if e == nil {
		return
	}
	e.mu.Lock()
	if e.settled {
		e.mu.Unlock()
		return
	}
	e.settled = true
	rc := e.rc
	group := e.group
	storeID := e.storeID
	tokens := e.tokens + extraTokens
	e.tokens = 0
	e.mu.Unlock()
	if rc != nil && tokens > 1e-12 {
		refundPDLimiterTokens(rc, group, storeID, resolveRUConfig(rc), tokens)
	}
}

type pagingRefundReqInfo struct {
	storeID            uint64
	predictedReadBytes uint64
}

func (*pagingRefundReqInfo) IsWrite() bool                { return false }
func (*pagingRefundReqInfo) WriteBytes() uint64           { return 0 }
func (*pagingRefundReqInfo) ReplicaNumber() int64         { return 1 }
func (r *pagingRefundReqInfo) StoreID() uint64            { return r.storeID }
func (*pagingRefundReqInfo) RequestSize() uint64          { return 0 }
func (*pagingRefundReqInfo) IsCop() bool                  { return true }
func (r *pagingRefundReqInfo) PredictedReadBytes() uint64 { return r.predictedReadBytes }
func (*pagingRefundReqInfo) AccessLocationType() resourceControlClient.AccessLocationType {
	return resourceControlClient.AccessUnknown
}

type pagingRefundRespInfo struct {
	kvCPU time.Duration
}

func (*pagingRefundRespInfo) ReadBytes() uint64      { return 0 }
func (r *pagingRefundRespInfo) KVCPU() time.Duration { return r.kvCPU }
func (*pagingRefundRespInfo) Succeed() bool          { return true }
func (*pagingRefundRespInfo) ResponseSize() uint64   { return 0 }

// refundPDLimiterTokens returns unused pre-reserved RU tokens (refundRU > 0)
// back to the group's token-bucket limiter without leaving residual read
// consumption in gc.mu.consumption or read penalty skew on storeID (which was
// already initialized in gc.mu.storeCounter by BeginLocalDirectPrewriteRC's
// OnRequestWait, so OnResponse advances storeCounter[storeID] and globalCounter
// by the exact same delta). Positive write expansions never use this helper;
// they go through OnRequestWait admission directly.
func refundPDLimiterTokens(
	rcInterceptor resourceControlClient.ResourceGroupKVInterceptor,
	resourceGroupName string,
	storeID uint64,
	cfg *resourceControlClient.RUConfig,
	refundRU float64,
) {
	if rcInterceptor == nil || refundRU <= 1e-12 {
		return
	}
	if adjuster, ok := rcInterceptor.(DirectTokenAdjuster); ok {
		adjuster.RefundTokens(resourceGroupName, refundRU)
		return
	}
	if cfg == nil {
		cfg = resolveRUConfig(rcInterceptor)
	}
	readBytesCost := float64(cfg.ReadBytesCost)
	if readBytesCost <= 0 {
		// Upstream pd/client@afa43111d149 exposes limiter.RefundTokens only via
		// cop-paging overestimate settlement when ReadBytesCost > 0.
		return
	}
	cpuMsCost := float64(cfg.CPUMsCost)
	var (
		estBytes    uint64
		kvCPU       time.Duration
		expectedCPU float64
		expectedRRU float64
	)
	if cpuMsCost > 0 {
		estBytes = uint64(math.Ceil(refundRU / readBytesCost))
		if estBytes == 0 {
			return
		}
		overshoot := float64(estBytes)*readBytesCost - refundRU
		if overshoot > 1e-12 {
			cpuNs := int64(math.Round((overshoot / cpuMsCost) * 1e6))
			if cpuNs > 0 {
				kvCPU = time.Duration(cpuNs)
				expectedCPU = float64(cpuNs) / 1e6
				expectedRRU = cpuMsCost * expectedCPU
			}
		}
	} else {
		// Without positive CPUMsCost to offset fractional read-byte overshoot,
		// never round up with math.Ceil (which would credit unreserved tokens and
		// allow subsequent requests to exceed the resource group's quota).
		estBytes = uint64(math.Floor((refundRU + 1e-12) / readBytesCost))
		if estBytes == 0 {
			return
		}
	}
	targetStoreID := storeID
	if targetStoreID == 0 {
		targetStoreID = math.MaxUint64
	}
	reporter, hasReporter := rcInterceptor.(directConsumptionReporter)
	if hasReporter && kvCPU > 0 {
		reporter.ReportConsumption(resourceGroupName, &rmpb.Consumption{
			TotalCpuTimeMs: -expectedCPU,
			RRU:            -expectedRRU,
		})
	}
	respDelta, err := rcInterceptor.OnResponse(
		resourceGroupName,
		&pagingRefundReqInfo{storeID: targetStoreID, predictedReadBytes: estBytes},
		&pagingRefundRespInfo{kvCPU: kvCPU},
	)
	if err != nil {
		if hasReporter && kvCPU > 0 {
			reporter.ReportConsumption(resourceGroupName, &rmpb.Consumption{
				TotalCpuTimeMs: expectedCPU,
				RRU:            expectedRRU,
			})
		}
		logutil.BgLogger().Warn(
			"failed to refund pre-reserved resource control tokens",
			zap.String("resourceGroup", resourceGroupName),
			zap.Uint64("storeID", storeID),
			zap.Float64("refundRU", refundRU),
			zap.Error(err),
		)
		return
	}
	if hasReporter && kvCPU > 0 && respDelta != nil && respDelta.TotalCpuTimeMs != expectedCPU {
		reporter.ReportConsumption(resourceGroupName, &rmpb.Consumption{
			TotalCpuTimeMs: expectedCPU - respDelta.TotalCpuTimeMs,
		})
	}
}

func cloneRMConsumption(c *rmpb.Consumption) *rmpb.Consumption {
	if c == nil {
		return nil
	}
	cp := *c
	return &cp
}

func negateConsumption(c *rmpb.Consumption) *rmpb.Consumption {
	if c == nil {
		return nil
	}
	return &rmpb.Consumption{
		RRU:                      -c.RRU,
		WRU:                      -c.WRU,
		ReadBytes:                -c.ReadBytes,
		WriteBytes:               -c.WriteBytes,
		TotalCpuTimeMs:           -c.TotalCpuTimeMs,
		SqlLayerCpuTimeMs:        -c.SqlLayerCpuTimeMs,
		KvReadRpcCount:           -c.KvReadRpcCount,
		KvWriteRpcCount:          -c.KvWriteRpcCount,
		ReadCrossAzTrafficBytes:  uint64(0) - c.ReadCrossAzTrafficBytes,
		WriteCrossAzTrafficBytes: uint64(0) - c.WriteCrossAzTrafficBytes,
		TikvRUV2:                 -c.TikvRUV2,
		TidbRUV2:                 -c.TidbRUV2,
		TiflashRUV2:              -c.TiflashRUV2,
	}
}

func subConsumption(target, base *rmpb.Consumption) *rmpb.Consumption {
	if target == nil {
		return nil
	}
	if base == nil {
		return cloneRMConsumption(target)
	}
	return &rmpb.Consumption{
		RRU:                      target.RRU - base.RRU,
		WRU:                      target.WRU - base.WRU,
		ReadBytes:                target.ReadBytes - base.ReadBytes,
		WriteBytes:               target.WriteBytes - base.WriteBytes,
		TotalCpuTimeMs:           target.TotalCpuTimeMs - base.TotalCpuTimeMs,
		SqlLayerCpuTimeMs:        target.SqlLayerCpuTimeMs - base.SqlLayerCpuTimeMs,
		KvReadRpcCount:           target.KvReadRpcCount - base.KvReadRpcCount,
		KvWriteRpcCount:          target.KvWriteRpcCount - base.KvWriteRpcCount,
		ReadCrossAzTrafficBytes:  target.ReadCrossAzTrafficBytes - base.ReadCrossAzTrafficBytes,
		WriteCrossAzTrafficBytes: target.WriteCrossAzTrafficBytes - base.WriteCrossAzTrafficBytes,
		TikvRUV2:                 target.TikvRUV2 - base.TikvRUV2,
		TidbRUV2:                 target.TidbRUV2 - base.TidbRUV2,
		TiflashRUV2:              target.TiflashRUV2 - base.TiflashRUV2,
	}
}

type directSettlement struct {
	resetWRU float64
	delta    *rmpb.Consumption
}

func buildDirectSettlement(paidWRU, wantWRU, diffBytes, diffWRU float64, diffAZ int64, alignExactWRU bool) *directSettlement {
	if diffBytes == 0 && diffWRU == 0 && diffAZ == 0 {
		return nil
	}
	if alignExactWRU && diffWRU != 0 && paidWRU+diffWRU != wantWRU {
		return &directSettlement{
			resetWRU: -paidWRU,
			delta: &rmpb.Consumption{
				WriteBytes:               diffBytes,
				WRU:                      wantWRU,
				WriteCrossAzTrafficBytes: uint64(diffAZ),
			},
		}
	}
	return &directSettlement{
		delta: &rmpb.Consumption{
			WriteBytes:               diffBytes,
			WRU:                      diffWRU,
			WriteCrossAzTrafficBytes: uint64(diffAZ),
		},
	}
}

func buildFullDirectSettlement(paidWRU, wantWRU float64, delta *rmpb.Consumption) *directSettlement {
	if delta == nil {
		return nil
	}
	if delta.WRU != 0 && paidWRU+delta.WRU != wantWRU {
		cp := *delta
		cp.WRU = wantWRU
		return &directSettlement{
			resetWRU: -paidWRU,
			delta:    &cp,
		}
	}
	return &directSettlement{delta: delta}
}

func reportDirectConsumptionDelta(
	rcInterceptor resourceControlClient.ResourceGroupKVInterceptor,
	resourceGroupName string,
	ruDetails *util.RUDetails,
	lement *directSettlement,
) {
	if lement == nil || lement.delta == nil {
		return
	}
	reporter, hasReporter := rcInterceptor.(directConsumptionReporter)
	if lement.resetWRU != 0 {
		reset := &rmpb.Consumption{WRU: lement.resetWRU}
		if hasReporter {
			reporter.ReportConsumption(resourceGroupName, reset)
		}
		if ruDetails != nil {
			ruDetails.Update(reset, 0)
		}
	}
	if hasReporter {
		reporter.ReportConsumption(resourceGroupName, lement.delta)
	}
	if ruDetails != nil {
		ruDetails.Update(lement.delta, 0)
	}
}

func resolveRUConfig(rcInterceptor resourceControlClient.ResourceGroupKVInterceptor) *resourceControlClient.RUConfig {
	if rcInterceptor != nil {
		if provider, ok := rcInterceptor.(interface {
			GetConfig() *resourceControlClient.RUConfig
		}); ok {
			if cfg := provider.GetConfig(); cfg != nil {
				return cfg
			}
		}
	}
	return resourceControlClient.DefaultRUConfig()
}

func calcWriteWRU(cfg *resourceControlClient.RUConfig, writeBytes, replicas int64) float64 {
	if cfg == nil {
		cfg = resourceControlClient.DefaultRUConfig()
	}
	if writeBytes < 0 {
		writeBytes = 0
	}
	if replicas <= 0 {
		replicas = 1
	}
	var c rmpb.Consumption
	calc := resourceControlClient.KVCalculator{RUConfig: cfg}
	calc.BeforeKVRequest(&c, resourcecontrol.NewRequestInfo(writeBytes, 0, replicas, false))
	return c.WRU
}

// LocalDirectFallbackRC carries the pre-charged penalty, override priority, and
// per-mutation identity & byte credits returned by BeginLocalDirect*RC so
// immediate fallback RPC(s) reconcile OnRequestWait accurately per mutation
// (including concurrent region splits, retries, and mixed batches).
type LocalDirectFallbackRC struct {
	Active               bool
	SkipOnceFastGet      bool
	Penalty              *rmpb.Consumption
	Priority             uint64
	PreChargedKeys       int64
	PreChargedWriteBytes int64
	ExpectedCmd          tikvrpc.CmdType
	ExpectedGroupName    string
	ExpectedStartVersion uint64
	HasExpectedStartVer  bool
	HasGetKey            bool
	GetKey               []byte
	MutationsLen         int
	MutationKeys         [4][]byte
	MutationCredits      [4]int64
	HasMutationCredits   bool
	// Store, replica count, request size and access location the precharge was
	// computed for. Zero PreChargedStoreID means unknown: placement is not checked.
	PreChargedStoreID     uint64
	PreChargedReplicas    int64
	PreChargedRequestSize uint64
	PreChargedAccess      resourceControlClient.AccessLocationType

	escrowed            bool
	escrowedInterceptor resourceControlClient.ResourceGroupKVInterceptor
	tokenReservation    *escrowedTokenState
}

// ReleaseUnused refunds any escrowed pre-request RU tokens if a precharged
// direct prewrite declined after admission and aborted before sending any
// fallback Prewrite RPC.
func (fb *LocalDirectFallbackRC) ReleaseUnused() {
	if fb == nil || fb.tokenReservation == nil {
		return
	}
	fb.tokenReservation.refundUnused()
}

// WithSkipOnceRequestWaitRC marks ctx so the immediate fallback RPC(s) reconcile
// against the pre-charged BeginLocalDirect*RC accounting once per mutation while
// attaching penalty at most once and running OnResponseWait normally.
func WithSkipOnceRequestWaitRC(ctx context.Context, fb LocalDirectFallbackRC) context.Context {
	if !fb.Active {
		return ctx
	}
	keys := int(fb.PreChargedKeys)
	if keys <= 0 {
		keys = max(fb.MutationsLen, 1)
	}
	prechargedBytes := fb.PreChargedWriteBytes
	if prechargedBytes <= 0 && fb.HasMutationCredits {
		for i := 0; i < fb.MutationsLen && i < len(fb.MutationCredits); i++ {
			prechargedBytes += fb.MutationCredits[i]
		}
	}
	baseReplicas := max(fb.PreChargedReplicas, 1)
	var prechargedCrossAZ int64
	if fb.PreChargedAccess != resourceControlClient.AccessUnknown {
		if prechargedBytes > 0 && baseReplicas > 1 {
			prechargedCrossAZ += prechargedBytes * (baseReplicas - 1)
		}
		if fb.PreChargedAccess == resourceControlClient.AccessCrossZone {
			prechargedCrossAZ += int64(fb.PreChargedRequestSize)
		}
	}
	s := &skipOnceRequestWaitRC{
		penalty:             fb.Penalty,
		priority:            fb.Priority,
		expectedCmd:         fb.ExpectedCmd,
		expectedGroup:       fb.ExpectedGroupName,
		startVersion:        fb.ExpectedStartVersion,
		hasStartVersion:     fb.HasExpectedStartVer || fb.ExpectedStartVersion != 0,
		hasGetKey:           fb.HasGetKey,
		getKey:              fb.GetKey,
		mutationsLen:        fb.MutationsLen,
		mutationKeys:        fb.MutationKeys,
		mutationCredits:     fb.MutationCredits,
		hasMutationCredits:  fb.HasMutationCredits,
		maxKeys:             keys,
		hasPlacement:        fb.PreChargedStoreID != 0,
		chargedStore:        fb.PreChargedStoreID,
		chargedReplicas:     fb.PreChargedReplicas,
		chargedReqSize:      fb.PreChargedRequestSize,
		chargedAccess:       fb.PreChargedAccess,
		prechargedBytes:     prechargedBytes,
		paidBaseReplicas:    baseReplicas,
		paidBytes:           float64(prechargedBytes),
		paidCrossAZ:         prechargedCrossAZ,
		escrowed:            fb.escrowed,
		escrowedInterceptor: fb.escrowedInterceptor,
		tokenReservation:    fb.tokenReservation,
	}
	return context.WithValue(ctx, skipOnceRequestWaitRCKey{}, s)
}

// CloseSkipOnceRequestWaitRC refunds any still-unsettled escrowed token
// reservation attached to ctx (for example when fallback prewrite aborts before
// issuing its first physical Prewrite RPC).
func CloseSkipOnceRequestWaitRC(ctx context.Context) {
	if ctx == nil {
		return
	}
	s, ok := ctx.Value(skipOnceRequestWaitRCKey{}).(*skipOnceRequestWaitRC)
	if !ok || s == nil || s.tokenReservation == nil {
		return
	}
	s.tokenReservation.refundUnused()
}

func consumeSkipOnceRequestWaitRC(ctx context.Context, req *tikvrpc.Request) (*rmpb.Consumption, uint64, bool) {
	penalty, priority, skippedAll, _, _, _, _, _ := consumeRequestWaitRC(ctx, req, nil, nil)
	return penalty, priority, skippedAll
}

func containsByteKey(list [][]byte, target []byte) bool {
	for _, item := range list {
		if bytes.Equal(item, target) {
			return true
		}
	}
	return false
}

func singleDeltaSlice(ri *resourcecontrol.RequestInfo) []*resourcecontrol.RequestInfo {
	if ri == nil {
		return nil
	}
	return []*resourcecontrol.RequestInfo{ri}
}

func consumeRequestWaitRC(
	ctx context.Context,
	req *tikvrpc.Request,
	reqInfo *resourcecontrol.RequestInfo,
	rcInterceptor resourceControlClient.ResourceGroupKVInterceptor,
) (
	penalty *rmpb.Consumption,
	priority uint64,
	skippedAll bool,
	deltaReqInfos []*resourcecontrol.RequestInfo,
	extraCrossAZRespBytes uint64,
	directDelta *directSettlement,
	commitFn func(),
	failFn func(extraCons *rmpb.Consumption),
) {
	s, ok := ctx.Value(skipOnceRequestWaitRCKey{}).(*skipOnceRequestWaitRC)
	if !ok || s == nil || req == nil {
		return nil, 0, false, nil, 0, nil, nil, nil
	}
	if (reqInfo != nil && reqInfo.Bypass()) || resourcecontrol.ShouldBypass(req) {
		return nil, 0, false, nil, 0, nil, nil, nil
	}
	if s.expectedGroup != "" && req.GetResourceControlContext().GetResourceGroupName() != s.expectedGroup {
		return nil, 0, false, nil, 0, nil, nil, nil
	}
	if s.expectedCmd != 0 && req.Type != s.expectedCmd {
		return nil, 0, false, nil, 0, nil, nil, nil
	}

	// The precharge's penalty is the consumption on other stores reported
	// for the precharged store: only a request to that store may carry it.
	reqStore := req.Context.GetPeer().GetStoreId()
	if reqInfo != nil {
		reqStore = reqInfo.StoreID()
	}
	sameStore := !s.hasPlacement || reqStore == 0 || reqStore == s.chargedStore
	takePenaltyOnce := func() *rmpb.Consumption {
		if sameStore && s.penalty != nil && s.penaltySent.CompareAndSwap(false, true) {
			return s.penalty
		}
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// 1. Explicit CmdGet precharge matching.
	// BeginLocalDirectGetRC already paid 1 read RPC base cost (0.475 RRU,
	// KvReadRpcCount = 1). Always skip a second OnRequestWait for the matched
	// CmdGet fallback and settle any unpaid cross-zone request bytes in OnResponseWait.
	if s.hasGetKey || req.Type == tikvrpc.CmdGet {
		if req.Type != tikvrpc.CmdGet || s.mutationsLen > 0 {
			return nil, 0, false, nil, 0, nil, nil, nil
		}
		g := req.Get()
		if s.hasGetKey {
			if g == nil || s.getConsumed || !bytes.Equal(g.Key, s.getKey) {
				return nil, 0, false, nil, 0, nil, nil, nil
			}
			if s.hasStartVersion && g.Version != 0 && g.Version != s.startVersion {
				return nil, 0, false, nil, 0, nil, nil, nil
			}
			s.getConsumed = true
		} else {
			if reqInfo != nil && s.baseRPCConsumed {
				return nil, 0, false, nil, 0, nil, nil, nil
			}
			var key []byte
			if g != nil {
				key = g.Key
			}
			if len(s.seenKeys) >= s.maxKeys || (len(key) > 0 && containsByteKey(s.seenKeys, key)) {
				return nil, 0, false, nil, 0, nil, nil, nil
			}
			s.seenKeys = append(s.seenKeys, append([]byte(nil), key...))
		}
		s.baseRPCConsumed = true
		pen := takePenaltyOnce()
		var extraCrossAZ uint64
		if reqInfo != nil && reqInfo.AccessLocationType() == resourceControlClient.AccessCrossZone {
			var paidCrossAZ uint64
			if s.hasPlacement && s.chargedAccess == resourceControlClient.AccessCrossZone {
				paidCrossAZ = s.chargedReqSize
			}
			if reqInfo.RequestSize() > paidCrossAZ {
				extraCrossAZ = reqInfo.RequestSize() - paidCrossAZ
			}
		}
		return pen, s.priority, true, nil, extraCrossAZ, nil, nil, nil
	}

	// Only CmdPrewrite can match prewrite precharges; auxiliary commands on the
	// same context (e.g. CmdResolveLock, CmdCheckTxnStatus) must never consume it.
	if req.Type != tikvrpc.CmdPrewrite {
		return nil, 0, false, nil, 0, nil, nil, nil
	}
	pw := req.Prewrite()
	if pw == nil {
		return nil, 0, false, nil, 0, nil, nil, nil
	}

	// 2. Explicit CmdPrewrite mutation bitmap + per-admitted-shard reconciliation.
	if s.mutationsLen > 0 {
		if len(pw.Mutations) == 0 {
			return nil, 0, false, nil, 0, nil, nil, nil
		}
		if s.hasStartVersion && pw.StartVersion != s.startVersion {
			return nil, 0, false, nil, 0, nil, nil, nil
		}
		var (
			matchedMask uint8
			anyKnownKey bool
			allMatched  = true
		)
		for _, m := range pw.Mutations {
			foundUnconsumed := false
			for i := 0; i < s.mutationsLen; i++ {
				if bytes.Equal(m.Key, s.mutationKeys[i]) {
					anyKnownKey = true
					bit := uint8(1) << uint(i)
					if (s.consumedMask&bit) == 0 && (matchedMask&bit) == 0 {
						matchedMask |= bit
						foundUnconsumed = true
						break
					}
				}
			}
			if !foundUnconsumed {
				allMatched = false
			}
		}
		if reqInfo == nil {
			if matchedMask == 0 || !allMatched {
				return nil, 0, false, nil, 0, nil, nil, nil
			}
			s.consumedMask |= matchedMask
			return takePenaltyOnce(), s.priority, true, nil, 0, nil, nil, nil
		}
		if !s.hasMutationCredits {
			if matchedMask == 0 {
				return nil, 0, false, nil, 0, nil, nil, nil
			}
			if !allMatched {
				return nil, s.priority, false, singleDeltaSlice(reqInfo), 0, nil, func() {
					s.mu.Lock()
					s.consumedMask |= matchedMask
					s.mu.Unlock()
				}, nil
			}
			if !s.baseRPCConsumed {
				s.consumedMask |= matchedMask
				s.baseRPCConsumed = true
				return takePenaltyOnce(), s.priority, true, nil, 0, nil, nil, nil
			}
			pen := takePenaltyOnce()
			return pen, s.priority, false, singleDeltaSlice(resourcecontrol.CloneRequestInfoWithCrossAZDelta(
				reqInfo, 0, 0, resourceControlClient.AccessUnknown,
			)), 0, nil, func() {
				s.mu.Lock()
				s.consumedMask |= matchedMask
				s.mu.Unlock()
			}, nil
		}
		if matchedMask == 0 && !(s.baseRPCConsumed && anyKnownKey) {
			return nil, 0, false, nil, 0, nil, nil, nil
		}
		cfg := resolveRUConfig(rcInterceptor)
		useEscrow := s.escrowed && rcInterceptor != nil && (s.escrowedInterceptor == nil || rcInterceptor == s.escrowedInterceptor)
		if useEscrow {
			if !s.baseRPCConsumed {
				s.baseRPCConsumed = true
				group := req.GetResourceControlContext().GetResourceGroupName()
				var shard1Cost rmpb.Consumption
				calc := resourceControlClient.KVCalculator{RUConfig: cfg}
				calc.BeforeKVRequest(&shard1Cost, reqInfo)
				reserved, hasRes := s.tokenReservation.peek(rcInterceptor)
				tokenDiff := shard1Cost.WRU - reserved
				if hasRes && tokenDiff > 1e-12 {
					// Exact algebraic decomposition of tokenDiff:
					//   tokenDiff == dR * baseWriteCost + netW * writeBytesCost
					// where dR = actualR - preR and netW = actualR*actualW - preR*preW.
					// When dR > 0 and netW >= 0, netW = q*dR + rem (0 <= rem < dR)
					// decomposes into 1 exact write OnRequestWait (rem == 0) or 2
					// exact write OnRequestWaits (rem > 0) with 0.0000000000 RU drift.
					baseWriteCost := calcWriteWRU(cfg, 0, 1)
					actualR := max(reqInfo.ReplicaNumber(), 1)
					preR := max(s.paidBaseReplicas, 1)
					actualW := int64(reqInfo.WriteBytes())
					preW := s.prechargedBytes
					dR := actualR - preR
					netW := actualR*actualW - preR*preW
					if baseWriteCost > 0 && dR > 0 && netW >= 0 {
						q := netW / dR
						rem := netW % dR
						var steps []*resourcecontrol.RequestInfo
						if rem == 0 {
							steps = []*resourcecontrol.RequestInfo{
								resourcecontrol.CloneRequestInfoWithReplicaAndCrossAZDelta(
									reqInfo, q, dR, 0, resourceControlClient.AccessUnknown,
								),
							}
						} else {
							steps = []*resourcecontrol.RequestInfo{
								resourcecontrol.CloneRequestInfoWithReplicaAndCrossAZDelta(
									reqInfo, q+1, rem, 0, resourceControlClient.AccessUnknown,
								),
								resourcecontrol.CloneRequestInfoWithReplicaAndCrossAZDelta(
									reqInfo, q, dR-rem, 0, resourceControlClient.AccessUnknown,
								),
							}
						}
						var deltaExpected rmpb.Consumption
						for _, st := range steps {
							calc.BeforeKVRequest(&deltaExpected, st)
						}
						reconcile := subConsumption(&shard1Cost, &deltaExpected)
						settlement := buildFullDirectSettlement(deltaExpected.WRU, shard1Cost.WRU, reconcile)
						pen := takePenaltyOnce()
						commitFn = func() {
							s.mu.Lock()
							s.consumedMask |= matchedMask
							s.mu.Unlock()
							_, _ = s.tokenReservation.take(rcInterceptor)
						}
						failFn = func(extraCons *rmpb.Consumption) {
							var extraWRU float64
							if extraCons != nil {
								extraWRU = extraCons.WRU
								if reporter, ok := rcInterceptor.(directConsumptionReporter); ok {
									reporter.ReportConsumption(group, negateConsumption(extraCons))
								}
							}
							s.tokenReservation.refundUnusedWithExtra(extraWRU)
						}
						return pen, s.priority, false, steps, 0, settlement, commitFn, failFn
					}
					// dR <= 0 or netW < 0: release pre-reservation first and admit
					// the full unmodified Shard 1 request via standard OnRequestWait.
					s.tokenReservation.refundUnused()
					pen := takePenaltyOnce()
					commitFn = func() {
						s.mu.Lock()
						s.consumedMask |= matchedMask
						s.mu.Unlock()
					}
					return pen, s.priority, false, nil, 0, nil, commitFn, nil
				}
				s.consumedMask |= matchedMask
				pen := takePenaltyOnce()
				if rem, ok := s.tokenReservation.take(rcInterceptor); ok {
					if refundRU := rem - shard1Cost.WRU; refundRU > 1e-12 {
						refundPDLimiterTokens(rcInterceptor, group, s.chargedStore, cfg, refundRU)
					}
				}
				return pen, s.priority, true, nil, 0, &directSettlement{delta: &shard1Cost}, nil, nil
			}
			// Subsequent split or retry shards go through normal OnRequestWait with
			// their unmodified reqInfo so admission gating, limiter token deduction,
			// consumption reporting, and RUDetails reflect only admitted shards.
			var pen *rmpb.Consumption
			if sameStore && s.penalty != nil && !s.penaltySent.Load() {
				pen = takePenaltyOnce()
			}
			return pen, s.priority, false, nil, 0, nil, func() {
				s.mu.Lock()
				s.consumedMask |= matchedMask
				s.mu.Unlock()
			}, nil
		}

		if !s.wruInitialized {
			s.paidWRU = calcWriteWRU(cfg, s.prechargedBytes, s.paidBaseReplicas)
			s.wruInitialized = true
		}
		nextConsumedMask := s.consumedMask | matchedMask
		fullMask := (uint8(1) << uint(s.mutationsLen)) - 1
		allPrechargedCovered := nextConsumedMask == fullMask

		actual := reqInfo.ReplicaNumber()
		if actual <= 0 {
			if s.hasPlacement && s.chargedReplicas > 0 {
				actual = s.chargedReplicas
			} else {
				actual = 1
			}
		}
		w := int64(reqInfo.WriteBytes())
		nextWantBytes := s.wantBytes + float64(w)
		nextWantWRU := s.wantWRU + calcWriteWRU(cfg, w, actual)

		reqAccess := reqInfo.AccessLocationType()
		var wantWireReqAZ uint64
		nextWantCrossAZ := s.wantCrossAZ
		if reqAccess != resourceControlClient.AccessUnknown {
			if actual > 1 && w > 0 {
				nextWantCrossAZ += w * (actual - 1)
			}
			if reqAccess == resourceControlClient.AccessCrossZone {
				wantWireReqAZ = reqInfo.RequestSize()
				nextWantCrossAZ += int64(wantWireReqAZ)
			}
		}

		// BeginLocalDirectPrewriteRC precharged 1 physical Prewrite RPC base cost.
		// The first matched physical fallback RPC always consumes that base RPC
		// (never double-charging KvWriteRpcCount on a 1-RPC fallback). Pass ONLY
		// unpaid wire-request cross-AZ bytes through OnResponseWait so PD's
		// per-store penalty counter never double-counts Raft replication bytes,
		// and settle any Raft cross-AZ or final-shard WRU/WriteBytes delta directly
		// via ReportConsumption.
		if !s.baseRPCConsumed {
			s.baseRPCConsumed = true
			s.consumedMask = nextConsumedMask
			s.wantBytes = nextWantBytes
			s.wantWRU = nextWantWRU
			s.wantCrossAZ = nextWantCrossAZ
			pen := takePenaltyOnce()

			var paidWireReqAZ uint64
			if s.chargedAccess == resourceControlClient.AccessCrossZone {
				paidWireReqAZ = s.chargedReqSize
			}
			var extraWireReqAZ uint64
			if wantWireReqAZ > paidWireReqAZ {
				extraWireReqAZ = wantWireReqAZ - paidWireReqAZ
			}
			s.paidCrossAZ += int64(extraWireReqAZ)

			var (
				diffBytes float64
				diffWRU   float64
				diffAZ    int64
			)
			prevPaidWRU := s.paidWRU
			if allPrechargedCovered {
				diffBytes = s.wantBytes - s.paidBytes
				diffWRU = s.wantWRU - s.paidWRU
				s.paidBytes = s.wantBytes
				s.paidWRU = s.wantWRU
				diffAZ = s.wantCrossAZ - s.paidCrossAZ
				s.paidCrossAZ = s.wantCrossAZ
			} else if remAZ := s.wantCrossAZ - s.paidCrossAZ; remAZ > 0 {
				diffAZ = remAZ
				s.paidCrossAZ += remAZ
			}
			directDelta = buildDirectSettlement(prevPaidWRU, s.wantWRU, diffBytes, diffWRU, diffAZ, allPrechargedCovered)
			return pen, s.priority, true, nil, extraWireReqAZ, directDelta, nil, nil
		}

		wCall := max(int64(0), int64(nextWantBytes-s.paidBytes))
		rCall := actual
		nextPaidBytes := s.paidBytes + float64(wCall)
		nextPaidWRU := s.paidWRU + calcWriteWRU(cfg, wCall, rCall)
		nextPaidCrossAZ := s.paidCrossAZ

		var raftOnCall int64
		if rCall > 1 && wCall > 0 {
			raftOnCall = wCall * (rCall - 1)
		}
		unpaidAZ := nextWantCrossAZ - s.paidCrossAZ
		var (
			waitReqInfo *resourcecontrol.RequestInfo
			diffAZ      int64
		)
		switch {
		case unpaidAZ == 0:
			waitReqInfo = resourcecontrol.CloneRequestInfoWithReplicaAndCrossAZDelta(
				reqInfo, wCall, rCall, 0, resourceControlClient.AccessUnknown,
			)
		case unpaidAZ == raftOnCall:
			nextPaidCrossAZ += unpaidAZ
			waitReqInfo = resourcecontrol.CloneRequestInfoWithReplicaAndCrossAZDelta(
				reqInfo, wCall, rCall, 0, resourceControlClient.AccessLocalZone,
			)
		case unpaidAZ > raftOnCall:
			nextPaidCrossAZ += unpaidAZ
			waitReqInfo = resourcecontrol.CloneRequestInfoWithReplicaAndCrossAZDelta(
				reqInfo, wCall, rCall, uint64(unpaidAZ-raftOnCall), resourceControlClient.AccessCrossZone,
			)
		default:
			waitReqInfo = resourcecontrol.CloneRequestInfoWithReplicaAndCrossAZDelta(
				reqInfo, wCall, rCall, 0, resourceControlClient.AccessUnknown,
			)
			if unpaidAZ > 0 || allPrechargedCovered {
				diffAZ = unpaidAZ
				nextPaidCrossAZ += unpaidAZ
			}
		}

		var (
			diffBytes float64
			diffWRU   float64
		)
		prevPaidWRU := nextPaidWRU
		if allPrechargedCovered {
			diffBytes = nextWantBytes - nextPaidBytes
			diffWRU = nextWantWRU - nextPaidWRU
			nextPaidBytes = nextWantBytes
			nextPaidWRU = nextWantWRU
		}
		directDelta = buildDirectSettlement(prevPaidWRU, nextWantWRU, diffBytes, diffWRU, diffAZ, allPrechargedCovered)
		var pen *rmpb.Consumption
		if sameStore && s.penalty != nil && !s.penaltySent.Load() {
			pen = takePenaltyOnce()
		}
		commitFn = func() {
			s.mu.Lock()
			s.consumedMask = nextConsumedMask
			s.wantBytes = nextWantBytes
			s.wantWRU = nextWantWRU
			s.wantCrossAZ = nextWantCrossAZ
			s.paidBytes = nextPaidBytes
			s.paidWRU = nextPaidWRU
			s.paidCrossAZ = nextPaidCrossAZ
			s.mu.Unlock()
		}
		return pen, s.priority, false, singleDeltaSlice(waitReqInfo), 0, directDelta, commitFn, nil
	}

	// 3. Key-budget mode when explicit precharged mutation keys were omitted
	// (e.g. unit tests passing LocalDirectFallbackRC{Active: true, PreChargedKeys: N}).
	if pw.StartVersion != 0 {
		if !s.hasStartVersion {
			s.startVersion = pw.StartVersion
			s.hasStartVersion = true
		} else if s.startVersion != pw.StartVersion {
			return nil, 0, false, nil, 0, nil, nil, nil
		}
	}
	if len(pw.Mutations) == 0 {
		if len(s.seenKeys) >= s.maxKeys {
			return nil, 0, false, nil, 0, nil, nil, nil
		}
		s.seenKeys = append(s.seenKeys, nil)
		pen := takePenaltyOnce()
		if reqInfo != nil && s.baseRPCConsumed {
			return pen, s.priority, false, singleDeltaSlice(resourcecontrol.CloneRequestInfoWithCrossAZDelta(
				reqInfo, 0, 0, resourceControlClient.AccessUnknown,
			)), 0, nil, nil, nil
		}
		s.baseRPCConsumed = true
		return pen, s.priority, true, nil, 0, nil, nil, nil
	}
	if len(s.seenKeys)+len(pw.Mutations) > s.maxKeys {
		return nil, 0, false, nil, 0, nil, nil, nil
	}
	for i, m := range pw.Mutations {
		if containsByteKey(s.seenKeys, m.Key) {
			return nil, 0, false, nil, 0, nil, nil, nil
		}
		for j := 0; j < i; j++ {
			if bytes.Equal(pw.Mutations[j].Key, m.Key) {
				return nil, 0, false, nil, 0, nil, nil, nil
			}
		}
	}
	for _, m := range pw.Mutations {
		s.seenKeys = append(s.seenKeys, append([]byte(nil), m.Key...))
	}
	pen := takePenaltyOnce()
	if reqInfo != nil && s.baseRPCConsumed {
		return pen, s.priority, false, singleDeltaSlice(resourcecontrol.CloneRequestInfoWithCrossAZDelta(
			reqInfo, 0, 0, resourceControlClient.AccessUnknown,
		)), 0, nil, nil, nil
	}
	s.baseRPCConsumed = true
	return pen, s.priority, true, nil, 0, nil, nil, nil
}

// LocalDirectGetRCState holds resource-control state across a direct local
// point Get or 1PC Prewrite call without allocating protobuf wrappers.
type LocalDirectGetRCState struct {
	groupName             string
	interceptor           resourceControlClient.ResourceGroupKVInterceptor
	reqInfo               resourcecontrol.RequestInfo
	respInfo              resourcecontrol.ResponseInfo
	ruDetails             *util.RUDetails
	penalty               *rmpb.Consumption
	priority              uint64
	preChargedKeys        int64
	expectedCmd           tikvrpc.CmdType
	startVersion          uint64
	hasStartVersion       bool
	hasGetKey             bool
	getKey                []byte
	mutationsLen          int
	mutationKeys          [4][]byte
	mutationCredits       [4]int64
	hasMutationCredits    bool
	hasRUDetails          bool
	deferredDirect        bool
	deferredCtx           context.Context
	escrowed              bool
	escrowCommitted       bool
	fallbackTaken         bool
	aborted               bool
	prechargedConsumption *rmpb.Consumption
	tokenReservation      *escrowedTokenState
}

// FallbackRC returns the pre-charged fallback metadata if BeginLocalDirect*RC
// ran OnRequestWait.
func (s *LocalDirectGetRCState) FallbackRC() LocalDirectFallbackRC {
	if s.interceptor == nil || s.aborted || s.escrowCommitted {
		return LocalDirectFallbackRC{}
	}
	if s.deferredDirect {
		s.fallbackTaken = true
		return LocalDirectFallbackRC{}
	}
	if s.escrowed && !s.fallbackTaken {
		s.fallbackTaken = true
		if s.ruDetails != nil && s.prechargedConsumption != nil {
			s.ruDetails.Update(negateConsumption(s.prechargedConsumption), 0)
		}
		var reserved float64
		if s.prechargedConsumption != nil {
			reserved = s.prechargedConsumption.WRU
		}
		s.tokenReservation = &escrowedTokenState{
			rc:      s.interceptor,
			group:   s.groupName,
			storeID: s.reqInfo.StoreID(),
			tokens:  reserved,
		}
	}
	keys := s.preChargedKeys
	if keys <= 0 {
		keys = 1
	}
	return LocalDirectFallbackRC{
		PreChargedStoreID:     s.reqInfo.StoreID(),
		PreChargedReplicas:    s.reqInfo.ReplicaNumber(),
		PreChargedRequestSize: s.reqInfo.RequestSize(),
		PreChargedAccess:      s.reqInfo.AccessLocationType(),
		Active:                true,
		Penalty:               s.penalty,
		Priority:              s.priority,
		PreChargedKeys:        keys,
		PreChargedWriteBytes:  int64(s.reqInfo.WriteBytes()),
		ExpectedCmd:           s.expectedCmd,
		ExpectedGroupName:     s.groupName,
		ExpectedStartVersion:  s.startVersion,
		HasExpectedStartVer:   s.hasStartVersion,
		HasGetKey:             s.hasGetKey,
		GetKey:                s.getKey,
		MutationsLen:          s.mutationsLen,
		MutationKeys:          s.mutationKeys,
		MutationCredits:       s.mutationCredits,
		HasMutationCredits:    s.hasMutationCredits,
		escrowed:              s.escrowed,
		escrowedInterceptor:   s.interceptor,
		tokenReservation:      s.tokenReservation,
	}
}

func commitLocalDirectPrewriteEscrow(ctx context.Context, state *LocalDirectGetRCState) error {
	if state == nil || state.interceptor == nil || state.escrowCommitted || state.fallbackTaken || state.aborted {
		return nil
	}
	if state.deferredDirect {
		commitCtx := ctx
		if commitCtx == nil {
			commitCtx = state.deferredCtx
		}
		if commitCtx == nil {
			commitCtx = context.Background()
		}
		consumption, penalty, waitDuration, priority, err := state.interceptor.OnRequestWait(commitCtx, state.groupName, &state.reqInfo)
		if err != nil {
			return err
		}
		state.escrowCommitted = true
		state.prechargedConsumption = cloneRMConsumption(consumption)
		state.penalty = penalty
		state.priority = uint64(priority)
		if state.ruDetails != nil {
			state.ruDetails.Update(consumption, waitDuration)
		}
		return nil
	}
	if !state.escrowed || state.prechargedConsumption == nil {
		return nil
	}
	if reporter, ok := state.interceptor.(directConsumptionReporter); ok {
		state.escrowCommitted = true
		reporter.ReportConsumption(state.groupName, state.prechargedConsumption)
	}
	return nil
}

// CommitLocalDirectPrewriteEscrow commits escrowed pre-request consumption when
// a direct local 1PC prewrite was submitted to the local engine (including
// post-submit undetermined outcomes where EndLocalDirectPrewriteRC does not run).
func CommitLocalDirectPrewriteEscrow(state *LocalDirectGetRCState) {
	if state == nil {
		return
	}
	_ = commitLocalDirectPrewriteEscrow(state.deferredCtx, state)
}

// AbortLocalDirectPrewriteRC reverses pre-request RUDetails and refunds any
// pre-reserved token-bucket quota when a direct local 1PC prewrite fails with a
// confirmed pre-submit error after BeginLocalDirectPrewriteRC succeeded.
func AbortLocalDirectPrewriteRC(state *LocalDirectGetRCState) {
	if state == nil || state.interceptor == nil || state.aborted || state.escrowCommitted || state.fallbackTaken {
		return
	}
	state.aborted = true
	if state.prechargedConsumption == nil {
		return
	}
	neg := negateConsumption(state.prechargedConsumption)
	if state.ruDetails != nil {
		state.ruDetails.Update(neg, 0)
	}
	if !state.escrowed {
		if reporter, ok := state.interceptor.(directConsumptionReporter); ok {
			reporter.ReportConsumption(state.groupName, neg)
		}
	}
	if (state.escrowed || isDirectTokenAdjuster(state.interceptor)) && state.prechargedConsumption.WRU > 1e-12 {
		refundPDLimiterTokens(
			state.interceptor,
			state.groupName,
			state.reqInfo.StoreID(),
			resolveRUConfig(state.interceptor),
			state.prechargedConsumption.WRU,
		)
	}
}

func isDirectTokenAdjuster(rc resourceControlClient.ResourceGroupKVInterceptor) bool {
	_, ok := rc.(DirectTokenAdjuster)
	return ok
}

// Active reports whether BeginLocalDirect*RC already charged pre-request RC.
func (s *LocalDirectGetRCState) Active() bool {
	return s.interceptor != nil
}

// RUDetails returns the RUDetails cached during BeginLocalDirectGetRC and
// whether the context lookup was already performed.
func (s *LocalDirectGetRCState) RUDetails() (*util.RUDetails, bool) {
	return s.ruDetails, s.hasRUDetails
}

// BeginLocalDirectGetRC applies resource-control pre-request accounting and
// populates penalty/override-priority fields on req.
func BeginLocalDirectGetRC(ctx context.Context, req *LocalDirectGetReq, accessLocation kv.AccessLocationType, state *LocalDirectGetRCState) error {
	if len(req.ResourceGroupName) == 0 {
		return nil
	}
	sw, _ := ResourceControlSwitch.Load().(bool)
	if !sw {
		return nil
	}
	rcInterceptor := ResourceControlInterceptor.Load()
	if rcInterceptor == nil {
		return nil
	}
	rc := *rcInterceptor
	resourcecontrol.InitDirectReadRequestInfo(&state.reqInfo, req.PeerStoreID, uint64(len(req.Key)), req.RequestSource, accessLocation)
	if state.reqInfo.Bypass() {
		return nil
	}
	if rc.IsBackgroundRequest(ctx, req.ResourceGroupName, req.RequestSource) {
		return nil
	}
	consumption, penalty, waitDuration, priority, err := rc.OnRequestWait(ctx, req.ResourceGroupName, &state.reqInfo)
	if err != nil {
		return err
	}
	if penalty != nil {
		req.PenaltyTotalCpuTimeMs = penalty.TotalCpuTimeMs
		req.PenaltyWriteBytes = penalty.WriteBytes
	}
	if req.OverridePriority == 0 {
		req.OverridePriority = uint64(priority)
	}
	state.groupName = req.ResourceGroupName
	state.interceptor = rc
	state.penalty = penalty
	state.priority = uint64(priority)
	state.hasRUDetails = true
	state.preChargedKeys = 1
	state.expectedCmd = tikvrpc.CmdGet
	state.startVersion = req.Version
	state.hasStartVersion = req.Version != 0
	state.hasGetKey = true
	state.getKey = req.Key
	if val := ctx.Value(util.RUDetailsCtxKey); val != nil {
		state.ruDetails = val.(*util.RUDetails)
		state.ruDetails.Update(consumption, waitDuration)
	}
	return nil
}

// EndLocalDirectGetRC applies resource-control post-response accounting for a
// direct local point Get call.
func EndLocalDirectGetRC(ctx context.Context, state *LocalDirectGetRCState, resp *LocalDirectGetResp) error {
	if state.interceptor == nil || resp == nil {
		return nil
	}
	state.respInfo = resourcecontrol.ResponseInfo{}
	resourcecontrol.InitDirectResponseInfo(
		&state.respInfo,
		resp.ProcessedVersionsSize,
		time.Duration(resp.ProcessWallTimeNs),
		uint64(len(resp.Value)),
	)
	consumption, waitDuration, err := state.interceptor.OnResponseWait(ctx, state.groupName, &state.reqInfo, &state.respInfo)
	if err != nil {
		return err
	}
	if state.ruDetails != nil {
		state.ruDetails.Update(consumption, waitDuration)
	}
	return nil
}

// BeginLocalDirectPrewriteRC applies resource-control pre-request accounting
// for a direct local 1PC Prewrite call and populates penalty/override-priority
// fields on req.
func BeginLocalDirectPrewriteRC(
	ctx context.Context,
	req *LocalDirectPrewriteReq,
	writeBytes, replicaNumber int64,
	requestSize uint64,
	accessLocation kv.AccessLocationType,
	state *LocalDirectGetRCState,
) error {
	if len(req.ResourceGroupName) == 0 {
		return nil
	}
	sw, _ := ResourceControlSwitch.Load().(bool)
	if !sw {
		return nil
	}
	rcInterceptor := ResourceControlInterceptor.Load()
	if rcInterceptor == nil {
		return nil
	}
	rc := *rcInterceptor
	resourcecontrol.InitDirectWriteRequestInfo(&state.reqInfo, req.PeerStoreID, writeBytes, replicaNumber, requestSize, req.RequestSource, accessLocation)
	if state.reqInfo.Bypass() {
		return nil
	}
	if rc.IsBackgroundRequest(ctx, req.ResourceGroupName, req.RequestSource) {
		return nil
	}
	if !canUseLocalDirectPrewriteRCForInterceptor(rc) {
		state.deferredDirect = true
		state.deferredCtx = ctx
		state.groupName = req.ResourceGroupName
		state.interceptor = rc
		state.hasRUDetails = true
		if val := ctx.Value(util.RUDetailsCtxKey); val != nil {
			state.ruDetails = val.(*util.RUDetails)
		}
		return nil
	}
	consumption, penalty, waitDuration, priority, err := rc.OnRequestWait(ctx, req.ResourceGroupName, &state.reqInfo)
	if err != nil {
		return err
	}
	state.prechargedConsumption = cloneRMConsumption(consumption)
	if pdCtrl, ok := rc.(pdTokenController); ok && consumption != nil {
		pdCtrl.ReportConsumption(req.ResourceGroupName, negateConsumption(consumption))
		state.escrowed = true
	}
	if penalty != nil {
		req.PenaltyTotalCpuTimeMs = penalty.TotalCpuTimeMs
		req.PenaltyWriteBytes = penalty.WriteBytes
	}
	if req.OverridePriority == 0 {
		req.OverridePriority = uint64(priority)
	}
	state.groupName = req.ResourceGroupName
	state.interceptor = rc
	state.penalty = penalty
	state.priority = uint64(priority)
	state.hasRUDetails = true
	state.preChargedKeys = int64(max(req.MutationsLen, 1))
	state.expectedCmd = tikvrpc.CmdPrewrite
	state.startVersion = req.StartVersion
	state.hasStartVersion = true
	if n := req.MutationsLen; n > 0 && n <= len(req.Mutations) {
		state.mutationsLen = n
		state.hasMutationCredits = true
		primaryIdx := 0
		var nonPrimarySum int64
		for i := 0; i < n; i++ {
			state.mutationKeys[i] = req.Mutations[i].Key
			if bytes.Equal(req.Mutations[i].Key, req.PrimaryLock) {
				primaryIdx = i
			}
		}
		for i := 0; i < n; i++ {
			if i == primaryIdx {
				continue
			}
			credit := int64(len(req.Mutations[i].Key) + len(req.Mutations[i].Value))
			state.mutationCredits[i] = credit
			nonPrimarySum += credit
		}
		primaryCredit := writeBytes - nonPrimarySum
		if primaryCredit < 0 {
			primaryCredit = 0
		}
		state.mutationCredits[primaryIdx] = primaryCredit
	}
	if val := ctx.Value(util.RUDetailsCtxKey); val != nil {
		state.ruDetails = val.(*util.RUDetails)
		state.ruDetails.Update(consumption, waitDuration)
	}
	return nil
}

// EndLocalDirectPrewriteRC applies resource-control post-response accounting
// for a direct local 1PC Prewrite call, matching resourcecontrol.MakeResponseInfo
// (which returns an empty ResponseInfo for PrewriteResponse).
func EndLocalDirectPrewriteRC(ctx context.Context, state *LocalDirectGetRCState, resp *LocalDirectPrewriteResp) error {
	if state == nil || state.interceptor == nil || resp == nil {
		return nil
	}
	if err := commitLocalDirectPrewriteEscrow(ctx, state); err != nil {
		return err
	}
	state.respInfo = resourcecontrol.ResponseInfo{}
	resourcecontrol.InitDirectResponseInfo(&state.respInfo, 0, 0, 0)
	consumption, waitDuration, err := state.interceptor.OnResponseWait(ctx, state.groupName, &state.reqInfo, &state.respInfo)
	if err != nil {
		return err
	}
	if state.ruDetails != nil {
		state.ruDetails.Update(consumption, waitDuration)
	}
	return nil
}

// buildResourceControlInterceptor builds a resource control interceptor with
// the given resource group name.
//
// Deprecated: embedded in `interceptedClient.SendRequest` directly to reduce overhead.
func buildResourceControlInterceptor( //nolint:unused
	ctx context.Context,
	req *tikvrpc.Request,
) interceptor.RPCInterceptor {
	if !ResourceControlSwitch.Load().(bool) {
		return nil
	}
	resourceGroupName := req.GetResourceControlContext().GetResourceGroupName()
	// When the group name is empty, we don't need to perform the resource control.
	if len(resourceGroupName) == 0 {
		return nil
	}

	rcInterceptor := ResourceControlInterceptor.Load()
	// No resource group interceptor is set.
	if rcInterceptor == nil {
		return nil
	}
	resourceControlInterceptor := *rcInterceptor

	ruDetails := ctx.Value(util.RUDetailsCtxKey)

	// Make the request info.
	reqInfo := resourcecontrol.MakeRequestInfo(req)
	// Build the interceptor.
	interceptFn := func(next interceptor.RPCInterceptorFunc) interceptor.RPCInterceptorFunc {
		return func(target string, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			// bypass some internal requests and it's may influence user experience. For example, the
			// request of `alter user password`, totally bypasses the resource control. it's not cost
			// many resources, but it's may influence the user experience.
			// If the resource group has background jobs, we should not record consumption and wait for it.
			// Background jobs will record and report in tikv side.
			if reqInfo.Bypass() || resourceControlInterceptor.IsBackgroundRequest(ctx, resourceGroupName, req.RequestSource) {
				return next(target, req)
			}

			consumption, penalty, waitDuration, priority, err := resourceControlInterceptor.OnRequestWait(ctx, resourceGroupName, reqInfo)
			if err != nil {
				return nil, err
			}
			req.GetResourceControlContext().Penalty = penalty
			// override request priority with resource group priority if it's not set.
			// Get the priority at tikv side has some performance issue, so we pass it
			// at client side. See: https://github.com/tikv/tikv/issues/15994 for more details.
			if req.GetResourceControlContext().OverridePriority == 0 {
				req.GetResourceControlContext().OverridePriority = uint64(priority)
			}
			if ruDetails != nil {
				detail := ruDetails.(*util.RUDetails)
				detail.Update(consumption, waitDuration)
			}

			resp, err := next(target, req)
			if resp != nil {
				respInfo := resourcecontrol.MakeResponseInfo(resp)
				consumption, waitDuration, err = resourceControlInterceptor.OnResponseWait(ctx, resourceGroupName, reqInfo, respInfo)
				if err != nil {
					return nil, err
				}
				if ruDetails != nil {
					detail := ruDetails.(*util.RUDetails)
					detail.Update(consumption, waitDuration)
				}
			}
			return resp, err
		}
	}
	return interceptor.NewRPCInterceptor("resource_control", interceptFn)
}
