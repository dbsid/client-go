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
	"context"
	"sync/atomic"
	"time"

	rmpb "github.com/pingcap/kvproto/pkg/resource_manager"
	"github.com/tikv/client-go/v2/internal/resourcecontrol"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/tikvrpc/interceptor"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
	resourceControlClient "github.com/tikv/pd/client/resource_group/controller"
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
	var ruDetails *util.RUDetails

	resourceGroupName, resourceControlInterceptor, reqInfo := getResourceControlInfo(ctx, req)
	if resourceControlInterceptor != nil {
		if skipPenalty, skipPriority, skipped := consumeSkipOnceRequestWaitRC(ctx, req); !skipped {
			consumption, penalty, waitDuration, priority, err := resourceControlInterceptor.OnRequestWait(ctx, resourceGroupName, reqInfo)
			if err != nil {
				return nil, err
			}
			rcCtx := req.GetResourceControlContext()
			rcCtx.Penalty = penalty
			// override request priority with resource group priority if it's not set.
			// Get the priority at tikv side has some performance issue, so we pass it
			// at client side. See: https://github.com/tikv/tikv/issues/15994 for more details.
			if rcCtx.OverridePriority == 0 {
				rcCtx.OverridePriority = uint64(priority)
			}

			if val := ctx.Value(util.RUDetailsCtxKey); val != nil {
				ruDetails = val.(*util.RUDetails)
				ruDetails.Update(consumption, waitDuration)
			}
		} else {
			rcCtx := req.GetResourceControlContext()
			if skipPenalty != nil {
				rcCtx.Penalty = skipPenalty
			}
			if rcCtx.OverridePriority == 0 && skipPriority != 0 {
				rcCtx.OverridePriority = skipPriority
			}
			if val := ctx.Value(util.RUDetailsCtxKey); val != nil {
				ruDetails = val.(*util.RUDetails)
			}
		}
	}

	if ctxInterceptor := interceptor.GetRPCInterceptorFromCtx(ctx); ctxInterceptor == nil {
		resp, err = r.Client.SendRequest(ctx, addr, req, timeout)
	} else {
		resp, err = ctxInterceptor.Wrap(func(target string, req *tikvrpc.Request) (*tikvrpc.Response, error) {
			return r.Client.SendRequest(ctx, target, req, timeout)
		})(addr, req)
	}

	if resourceControlInterceptor != nil && resp != nil {
		respInfo := resourcecontrol.MakeResponseInfo(resp)
		consumption, waitDuration, err := resourceControlInterceptor.OnResponseWait(ctx, resourceGroupName, reqInfo, respInfo)
		if err != nil {
			return nil, err
		}
		if ruDetails != nil {
			ruDetails.Update(consumption, waitDuration)
		}
	}

	return resp, err
}

func (r interceptedClient) SendRequestAsync(ctx context.Context, addr string, req *tikvrpc.Request, cb async.Callback[*tikvrpc.Response]) {
	// since all async requests processed by one runloop share the same resource group, if the quota is exceeded, all
	// requests/responses shall wait for the tokens, thus it's ok to call OnRequestWait/OnResponseWait synchronously.
	resourceGroupName, resourceControlInterceptor, reqInfo := getResourceControlInfo(ctx, req)
	if resourceControlInterceptor != nil {
		var ruDetails *util.RUDetails
		if skipPenalty, skipPriority, skipped := consumeSkipOnceRequestWaitRC(ctx, req); !skipped {
			consumption, penalty, waitDuration, priority, err := resourceControlInterceptor.OnRequestWait(ctx, resourceGroupName, reqInfo)
			if err != nil {
				cb.Invoke(nil, err)
				return
			}
			rcCtx := req.GetResourceControlContext()
			rcCtx.Penalty = penalty
			// override request priority with resource group priority if it's not set.
			// Get the priority at tikv side has some performance issue, so we pass it
			// at client side. See: https://github.com/tikv/tikv/issues/15994 for more details.
			if rcCtx.OverridePriority == 0 {
				rcCtx.OverridePriority = uint64(priority)
			}
			if val := ctx.Value(util.RUDetailsCtxKey); val != nil {
				ruDetails = val.(*util.RUDetails)
				ruDetails.Update(consumption, waitDuration)
			}
		} else {
			rcCtx := req.GetResourceControlContext()
			if skipPenalty != nil {
				rcCtx.Penalty = skipPenalty
			}
			if rcCtx.OverridePriority == 0 && skipPriority != 0 {
				rcCtx.OverridePriority = skipPriority
			}
			if val := ctx.Value(util.RUDetailsCtxKey); val != nil {
				ruDetails = val.(*util.RUDetails)
			}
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
				respInfo := resourcecontrol.MakeResponseInfo(resp)
				consumption, waitDuration, err := resourceControlInterceptor.OnResponseWait(ctx, resourceGroupName, reqInfo, respInfo)
				if err != nil {
					return nil, err
				}
				if ruDetails != nil {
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

type skipOnceRequestWaitRC struct {
	remainingKeys atomic.Int64
	penaltySent   atomic.Bool
	penalty       *rmpb.Consumption
	priority      uint64
}

// LocalDirectFallbackRC carries the pre-charged penalty, override priority, and
// key budget returned by BeginLocalDirect*RC so immediate fallback RPC(s) skip
// duplicate OnRequestWait calls (including when a multi-key 1PC batch splits
// across regions on fallback).
type LocalDirectFallbackRC struct {
	Active          bool
	SkipOnceFastGet bool
	Penalty         *rmpb.Consumption
	Priority        uint64
	PreChargedKeys  int64
}

// WithSkipOnceRequestWaitRC marks ctx so the immediate fallback RPC(s) skip
// OnRequestWait (already accounted by BeginLocalDirect*RC) while applying the
// pre-charged penalty/override priority and running OnResponseWait normally.
func WithSkipOnceRequestWaitRC(ctx context.Context, fb LocalDirectFallbackRC) context.Context {
	keys := fb.PreChargedKeys
	if keys <= 0 {
		keys = 1
	}
	s := &skipOnceRequestWaitRC{
		penalty:  fb.Penalty,
		priority: fb.Priority,
	}
	s.remainingKeys.Store(keys)
	return context.WithValue(ctx, skipOnceRequestWaitRCKey{}, s)
}

func consumeSkipOnceRequestWaitRC(ctx context.Context, req *tikvrpc.Request) (*rmpb.Consumption, uint64, bool) {
	s, ok := ctx.Value(skipOnceRequestWaitRCKey{}).(*skipOnceRequestWaitRC)
	if !ok || s == nil {
		return nil, 0, false
	}
	need := int64(1)
	if req != nil && req.Type == tikvrpc.CmdPrewrite {
		if pw := req.Prewrite(); pw != nil && len(pw.Mutations) > 0 {
			need = int64(len(pw.Mutations))
		}
	}
	for {
		cur := s.remainingKeys.Load()
		if cur < need {
			if cur > 0 {
				s.remainingKeys.CompareAndSwap(cur, 0)
			}
			return nil, 0, false
		}
		if s.remainingKeys.CompareAndSwap(cur, cur-need) {
			var penalty *rmpb.Consumption
			if s.penalty != nil && s.penaltySent.CompareAndSwap(false, true) {
				penalty = s.penalty
			}
			return penalty, s.priority, true
		}
	}
}

// LocalDirectGetRCState holds resource-control state across a direct local
// point Get or 1PC Prewrite call without allocating protobuf wrappers.
type LocalDirectGetRCState struct {
	groupName      string
	interceptor    resourceControlClient.ResourceGroupKVInterceptor
	reqInfo        resourcecontrol.RequestInfo
	respInfo       resourcecontrol.ResponseInfo
	ruDetails      *util.RUDetails
	penalty        *rmpb.Consumption
	priority       uint64
	preChargedKeys int64
	hasRUDetails   bool
}

// FallbackRC returns the pre-charged fallback metadata if BeginLocalDirect*RC
// ran OnRequestWait.
func (s *LocalDirectGetRCState) FallbackRC() LocalDirectFallbackRC {
	if s.interceptor == nil {
		return LocalDirectFallbackRC{}
	}
	keys := s.preChargedKeys
	if keys <= 0 {
		keys = 1
	}
	return LocalDirectFallbackRC{
		Active:         true,
		Penalty:        s.penalty,
		Priority:       s.priority,
		PreChargedKeys: keys,
	}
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
	state.preChargedKeys = int64(max(req.MutationsLen, 1))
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
	if state.interceptor == nil || resp == nil {
		return nil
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
