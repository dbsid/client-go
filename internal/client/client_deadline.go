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
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"github.com/tikv/client-go/v2/tikvrpc"
)

type onceAttemptDeadlineKey struct{}

type onceAttemptDeadline struct {
	deadline time.Time
	used     atomic.Bool
}

// WithOnceAttemptDeadline binds a one-shot absolute deadline to ctx for the
// very next unary RPC send attempt. KVSnapshot.Get uses this when direct local
// execution ran and directStart + s.readTimeout is earlier than ctx.Deadline()
// (or ctx carries no deadline) so a slow direct-local fast-path miss shares the
// remaining readTimeout budget with the first fallback RPC attempt without
// poisoning subsequent replica failovers or retries.
func WithOnceAttemptDeadline(ctx context.Context, deadline time.Time) context.Context {
	if deadline.IsZero() {
		return ctx
	}
	return context.WithValue(ctx, onceAttemptDeadlineKey{}, &onceAttemptDeadline{deadline: deadline})
}

// ConsumeOnceAttemptDeadline consumes and returns a one-shot attempt deadline
// attached to ctx, if any has not yet been used.
func ConsumeOnceAttemptDeadline(ctx context.Context) (time.Time, bool) {
	return consumeOnceAttemptDeadline(ctx)
}

func consumeOnceAttemptDeadline(ctx context.Context) (time.Time, bool) {
	d, ok := ctx.Value(onceAttemptDeadlineKey{}).(*onceAttemptDeadline)
	if !ok || d == nil || !d.used.CompareAndSwap(false, true) {
		return time.Time{}, false
	}
	return d.deadline, true
}

func isStreamingRequest(tp tikvrpc.CmdType) bool {
	return tp == tikvrpc.CmdCopStream || tp == tikvrpc.CmdBatchCop || tp == tikvrpc.CmdMPPConn
}

// computeAttemptDeadline returns the effective deadline for a single RPC send
// attempt as the earlier of ctx.Deadline() (if any) and now + timeout (when
// hasExplicitTimeout && timeout > 0). When neither is set, hasDeadline is false
// ("no deadline").
func computeAttemptDeadline(ctx context.Context, timeout time.Duration, hasExplicitTimeout bool) (time.Time, bool) {
	ctxDeadline, hasCtxDeadline := ctx.Deadline()
	if hasExplicitTimeout && timeout > 0 {
		tDeadline := time.Now().Add(timeout)
		if !hasCtxDeadline || tDeadline.Before(ctxDeadline) {
			return tDeadline, true
		}
	}
	if hasCtxDeadline {
		return ctxDeadline, true
	}
	return time.Time{}, false
}

// remainingAttemptBudget recomputes the remaining duration before deadline prior
// to each transport stage within a single RPC attempt.
func remainingAttemptBudget(ctx context.Context, deadline time.Time, hasDeadline bool) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return 0, errors.WithStack(err)
	}
	if !hasDeadline {
		return 0, nil
	}
	rem := time.Until(deadline)
	if rem <= 0 {
		if err := ctx.Err(); err != nil {
			return 0, errors.WithStack(err)
		}
		return 0, errors.WithStack(context.DeadlineExceeded)
	}
	return rem, nil
}

// clampMaxExecutionDurationMs converts a positive budget to ceiling milliseconds,
// clamping positive sub-millisecond durations to 1ms so they never truncate to 0
// ("no execution timeout") on the wire.
func clampMaxExecutionDurationMs(current uint64, budget time.Duration, hasDeadline bool) uint64 {
	if !hasDeadline {
		return current
	}
	var ms uint64
	if budget <= 0 {
		ms = 1
	} else {
		ms = uint64((budget + time.Millisecond - 1) / time.Millisecond)
		if ms == 0 {
			ms = 1
		}
	}
	if current == 0 || ms < current {
		return ms
	}
	return current
}

// attachContextWithBudget attaches a sub-request kvrpcpb.Context whose
// MaxExecutionDurationMs is clamped to budget (when hasDeadline is true) while
// preserving req.Context.MaxExecutionDurationMs intact for upper-layer retries.
func attachContextWithBudget(req *tikvrpc.Request, budget time.Duration, hasDeadline bool) {
	origMaxExec := req.Context.MaxExecutionDurationMs
	rpcCtx := req.Context
	if hasDeadline {
		rpcCtx.MaxExecutionDurationMs = clampMaxExecutionDurationMs(origMaxExec, budget, true)
	}
	tikvrpc.AttachContext(req, rpcCtx)
	req.Context.MaxExecutionDurationMs = origMaxExec
}
