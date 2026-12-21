// Copyright 2025 TiKV Authors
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
	"fmt"
	"runtime/trace"
	"sync/atomic"
	"time"

	"github.com/opentracing/opentracing-go"
	"github.com/pkg/errors"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/internal/logutil"
	"github.com/tikv/client-go/v2/internal/resourcecontrol"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
	"go.uber.org/zap"
)

// SendRequestAsync sends a request to the target address asynchronously.
func (c *RPCClient) SendRequestAsync(ctx context.Context, addr string, req *tikvrpc.Request, cb async.Callback[*tikvrpc.Response]) {
	var err error

	if atomic.LoadUint32(&c.idleNotify) != 0 && atomic.CompareAndSwapUint32(&c.idleNotify, 1, 0) {
		go c.recycleIdleConnArray()
	}

	if config.GetGlobalConfig().TiKVClient.MaxBatchSize == 0 {
		cb.Invoke(nil, errors.New("batch client is disabled"))
		return
	}
	if req.StoreTp != tikvrpc.TiKV {
		cb.Invoke(nil, errors.New("unsupported store type: "+req.StoreTp.Name()))
		return
	}

	var regionRPC *trace.Region
	if trace.IsEnabled() {
		regionRPC = trace.StartRegion(ctx, req.Type.String())
	}
	spanRPC := opentracing.SpanFromContext(ctx)
	if spanRPC != nil && spanRPC.Tracer() != nil {
		spanRPC = spanRPC.Tracer().StartSpan(fmt.Sprintf("rpcClient.SendRequestAsync, region ID: %d, type: %s", req.RegionId, req.Type), opentracing.ChildOf(spanRPC.Context()))
		ctx = opentracing.ContextWithSpan(ctx, spanRPC)
	}

	traceHandedOff := false
	finishTrace := func() {
		if traceHandedOff {
			return
		}
		traceHandedOff = true
		if spanRPC != nil {
			spanRPC.Finish()
		}
		if regionRPC != nil {
			regionRPC.End()
		}
	}
	defer finishTrace()

	useCodec := c.option != nil && c.option.codec != nil
	if useCodec {
		req, err = c.option.codec.EncodeRequest(req)
		if err != nil {
			finishTrace()
			cb.Invoke(nil, err)
			return
		}
	}

	// tidb-one: dispatch local fast reads asynchronously through a bounded
	// cancellable worker pool when an Executor (e.g. multi-region BatchGet
	// RunLoop) is provided so submission never blocks subsequent batches,
	// while preserving the inline zero-overhead fast path for nil-executor callers.
	attemptDeadline, hasDeadline := computeAttemptDeadline(ctx, 0, false)
	fastStatus := localFastMiss
	ranLocalFast := false
	localStore := c.localStoreFor(addr, req)
	if localStore != nil {
		if cb.Executor() != nil {
			if c.isLocalFastCandidate(localStore, req) &&
				!(req.Type == tikvrpc.CmdGet && consumeSkipOnceLocalFastGet(ctx)) {
				traceHandedOff = true
				c.sendRequestAsyncLocalFast(ctx, localStore, addr, req, cb, regionRPC, spanRPC, useCodec)
				return
			}
		} else {
			remFast, fastBudgetErr := remainingAttemptBudget(ctx, attemptDeadline, hasDeadline)
			if fastBudgetErr != nil && !c.closed.Load() {
				getLocalCmdMetric(req.Type).err.Inc()
				finishTrace()
				invokeOrScheduleCallback(cb, nil, fastBudgetErr)
				return
			}
			var (
				fastResp *tikvrpc.Response
				fastErr  error
			)
			ranLocalFast = true
			fastResp, fastStatus, fastErr = c.sendRequestLocalFast(ctx, spanRPC, addr, req, remFast, hasDeadline, true)
			if fastStatus == localFastHandled {
				finishTrace()
				if useCodec && fastErr == nil {
					fastResp, fastErr = c.option.codec.DecodeResponse(req, fastResp)
				}
				cb.Invoke(fastResp, fastErr)
				return
			}
		}
	}

	// Recompute remaining budget before attaching wire timeout or falling back
	// to gRPC / generic local execution.
	remAfterFast, budgetErr := remainingAttemptBudget(ctx, attemptDeadline, hasDeadline)
	if budgetErr != nil && !c.closed.Load() {
		if (ranLocalFast || localStore != nil) && fastStatus != localFastFallbackGRPC {
			getLocalCmdMetric(req.Type).err.Inc()
		}
		finishTrace()
		invokeOrScheduleCallback(cb, nil, budgetErr)
		return
	}
	attachContextWithBudget(req, remAfterFast, hasDeadline)

	// ToBatchCommandsRequest should be called after all modifications to req are done.
	batchReq := req.ToBatchCommandsRequest()
	if batchReq == nil {
		finishTrace()
		cb.Invoke(nil, errors.New("unsupported request type: "+req.Type.String()))
		return
	}

	// tidb-one: the in-process store is served without the gRPC pool.
	if fastStatus != localFastFallbackGRPC {
		if c.sendRequestAsyncLocal(ctx, addr, req, batchReq, cb, regionRPC, spanRPC, useCodec) {
			traceHandedOff = true
			return
		}
	}

	// TODO(zyguan): If the client created `WithGRPCDialOptions(grpc.WithBlock())`, `getConnPool` might be blocked for
	// a while when the corresponding conn array is uninitialized. However, since tidb won't set this option, we just
	// keep `getConnPool` synchronous for now.
	connPool, err := c.getConnPool(addr, true)
	if err != nil {
		finishTrace()
		cb.Invoke(nil, err)
		return
	}
	remPostPool, budgetErr := remainingAttemptBudget(ctx, attemptDeadline, hasDeadline)
	if budgetErr != nil && !c.closed.Load() {
		finishTrace()
		invokeOrScheduleCallback(cb, nil, budgetErr)
		return
	}
	if hasDeadline {
		attachContextWithBudget(req, remPostPool, true)
		batchReq = req.ToBatchCommandsRequest()
		if batchReq == nil {
			finishTrace()
			cb.Invoke(nil, errors.New("unsupported request type: "+req.Type.String()))
			return
		}
	}

	if err := encodeRequestCmd(batchReq); err != nil {
		finishTrace()
		cb.Invoke(nil, err)
		return
	}
	if _, budgetErr := remainingAttemptBudget(ctx, attemptDeadline, hasDeadline); budgetErr != nil && !c.closed.Load() {
		releaseEncodedBatchCmd(batchReq)
		finishTrace()
		invokeOrScheduleCallback(cb, nil, budgetErr)
		return
	}
	traceHandedOff = true

	var (
		storeMetrics = connPool.getStoreMetrics(req.Context.GetPeer().GetStoreId())
		entry        = &batchCommandsEntry{
			ctx:                 ctx,
			req:                 batchReq,
			cb:                  cb,
			batchRequestMetrics: storeMetrics.batchReqStage,
			forwardedHost:       req.ForwardedHost,
			canceled:            0,
			err:                 nil,
			pri:                 req.GetResourceControlContext().GetOverridePriority(),
			reqArriveAt:         time.Now(),
		}
		stop func() bool
	)

	// defer post actions
	entry.cb.Inject(func(resp *tikvrpc.Response, err error) (*tikvrpc.Response, error) {
		if stop != nil {
			stop()
		}

		elapsed := time.Since(entry.reqArriveAt)

		// batch client metrics
		observeBatchRequestCompletion(entry, err)

		// rpc metrics
		storeMetrics.updateRPCMetrics(req, resp, elapsed)
		if resp != nil && !resourcecontrol.MakeRequestInfo(req).Bypass() {
			collectRUV2FromExecDetails(ctx, resp.GetExecDetailsV2())
		}

		// tracing
		if spanRPC != nil {
			if util.TraceExecDetailsEnabled(ctx) {
				if si := buildSpanInfoFromResp(resp); si != nil {
					si.addTo(spanRPC, entry.reqArriveAt)
				}
			}
			spanRPC.Finish()
		}
		if regionRPC != nil {
			regionRPC.End()
		}

		// codec
		if useCodec && err == nil {
			resp, err = c.option.codec.DecodeResponse(req, resp)
		}

		return resp, WrapErrConn(err, connPool)
	})

	stop = context.AfterFunc(ctx, func() {
		logutil.Logger(ctx).Debug("async send request cancelled (context done)", zap.String("to", addr), zap.Error(ctx.Err()))
		entry.error(ctx.Err())
		atomic.StoreInt32(&entry.canceled, 1)
	})

	batchConn := connPool.batchConn
	if val, err := util.EvalFailpoint("mockBatchCommandsChannelFullOnAsyncSend"); err == nil {
		mockBatchCommandsChannelFullOnAsyncSend(ctx, batchConn, cb, val)
	}
	select {
	case batchConn.batchCommandsCh <- entry:
		// will be fulfilled in batch send/recv loop.
	case <-ctx.Done():
		// will be fulfilled by the after callback of ctx.
	case <-batchConn.closed:
		if stop != nil {
			stop()
		}
		logutil.Logger(ctx).Debug("async send request cancelled (conn closed)", zap.String("to", addr))
		cb.Invoke(nil, errors.New("batchConn closed"))
	}
}

func mockBatchCommandsChannelFullOnAsyncSend(ctx context.Context, batchConn *batchConn, cb async.Callback[*tikvrpc.Response], val any) {
	var dur time.Duration
	switch v := val.(type) {
	case int:
		dur = time.Duration(v) * time.Millisecond
	case string:
		dur, _ = time.ParseDuration(v)
	}
	if dur > 0 {
		logutil.Logger(ctx).Info("[failpoint] mock channel full for " + dur.String())
		select {
		case <-time.After(dur):
		case <-ctx.Done():
		case <-batchConn.closed:
			cb.Invoke(nil, errors.New("batchConn closed"))
		}
	} else {
		logutil.Logger(ctx).Info("[failpoint] mock channel full")
		select {
		case <-ctx.Done():
		case <-batchConn.closed:
			cb.Invoke(nil, errors.New("batchConn closed"))
		}
	}
}
