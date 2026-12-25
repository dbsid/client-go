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
	"reflect"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/opentracing/opentracing-go"
	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/resourcecontrol"
	"github.com/tikv/client-go/v2/metrics"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
)

// ErrLocalStoreUnavailable is returned by LocalStore.Call when the in-process
// store cannot serve the request (for example it is starting or stopping). The
// client then sends the request through gRPC instead.
var ErrLocalStoreUnavailable = errors.New("local store is unavailable")

// LocalPreSubmitError wraps an error returned by a LocalDirectPrewriteStore
// before submitting the 1PC write to local Raft (for example pre-submit
// context cancellation or deadline expiry). Callers unwrap it so the
// transaction is NOT marked ErrResultUndetermined when nothing was submitted.
type LocalPreSubmitError struct {
	Err error
}

func (e *LocalPreSubmitError) Error() string {
	if e == nil || e.Err == nil {
		return "local prewrite aborted before submission"
	}
	return e.Err.Error()
}

func (e *LocalPreSubmitError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// WrapLocalPreSubmitError marks err as occurring prior to Raft submission.
func WrapLocalPreSubmitError(err error) error {
	if err == nil {
		return nil
	}
	return &LocalPreSubmitError{Err: err}
}

// UnwrapLocalPreSubmitError returns the underlying error if err occurred
// strictly prior to submitting a local 1PC prewrite to Raft.
func UnwrapLocalPreSubmitError(err error) (error, bool) {
	var preErr *LocalPreSubmitError
	if errors.As(err, &preErr) && preErr.Err != nil {
		return preErr.Err, true
	}
	return nil, false
}

// LocalStore is a TiKV store running in the same process as the client.
//
// When the target of a request is a local store, RPCClient skips gRPC and the
// batch-commands send/recv loops: the request is encoded once as a
// tikvpb.BatchCommandsRequest_Request and handed to Call, which executes it in
// process and decodes the tikvpb.BatchCommandsResponse_Response into resp.
// Codec, metrics, tracing and resource-control accounting stay identical to
// the gRPC path because the substitution happens below them.
type LocalStore interface {
	// IsLocal reports whether requests for storeID at addr are served in process.
	// storeID can be 0 if the caller does not know it.
	IsLocal(addr string, storeID uint64) bool
	// Call executes one encoded tikvpb.BatchCommandsRequest_Request. The req
	// buffer is only valid during the call. Call must return when ctx is done
	// or timeout (if positive) passes, as the gRPC path does, and must not
	// hold an OS thread while the store works: callers can have thousands of
	// requests in flight.
	Call(ctx context.Context, req []byte, resp *tikvpb.BatchCommandsResponse_Response, timeout time.Duration) error
}

// LocalHealthReporter is implemented by a LocalStore that reports the health
// feedback TiKV attaches to batch-commands responses over gRPC (slow score,
// noisy resource groups). The client asks for it at most once per returned
// interval while it sends local requests and passes it to the region cache,
// as it does for feedback that arrives on a gRPC stream.
type LocalHealthReporter interface {
	HealthFeedback() (feedback *kvrpcpb.HealthFeedback, interval time.Duration, err error)
}

type skipOnceLocalFastGetKey struct{}

// WithSkipOnceLocalFastGet marks ctx so the very next eligible local CmdGet
// skips LocalFastSyncStore.CallGetSync once and goes straight to
// LocalStore.Call. KVSnapshot.Get sets this when LocalDirectGetStore already
// attempted the synchronous C ABI and received WOULD_BLOCK, avoiding a second
// doomed synchronous FFI call before reading the structured KeyError/RegionError
// on Attempt 1 while keeping CallGetSync active for subsequent retries.
func WithSkipOnceLocalFastGet(ctx context.Context) context.Context {
	return context.WithValue(ctx, skipOnceLocalFastGetKey{}, &atomic.Bool{})
}

func consumeSkipOnceLocalFastGet(ctx context.Context) bool {
	flag, ok := ctx.Value(skipOnceLocalFastGetKey{}).(*atomic.Bool)
	return ok && flag != nil && flag.CompareAndSwap(false, true)
}

// LocalFastSyncStore is an optional interface implemented by a LocalStore that
// executes common point Get, BatchGet, and single/multi-key PessimisticLock
// calls directly over a flat C ABI without protobuf serialization on the happy
// path. Returning handled == false (with err == nil) or ErrLocalStoreUnavailable
// must guarantee that no side effects occurred and neither reqCtx nor req was
// mutated so the caller can safely fall back.
type LocalFastSyncStore interface {
	CallGetSync(ctx context.Context, reqCtx *kvrpcpb.Context, req *kvrpcpb.GetRequest) (resp *kvrpcpb.GetResponse, handled bool, err error)
	CallBatchGetSync(ctx context.Context, reqCtx *kvrpcpb.Context, req *kvrpcpb.BatchGetRequest) (resp *kvrpcpb.BatchGetResponse, handled bool, err error)
	CallPessimisticLockSync(ctx context.Context, reqCtx *kvrpcpb.Context, req *kvrpcpb.PessimisticLockRequest) (resp *kvrpcpb.PessimisticLockResponse, handled bool, err error)
}

// LocalFastCopSyncStore is an optional interface implemented by a LocalStore
// that executes unary DAG Coprocessor calls synchronously without outer
// protobuf serialization. Returning handled == false (with err == nil) or
// ErrLocalStoreUnavailable must leave no side effects.
type LocalFastCopSyncStore interface {
	CallCopSync(ctx context.Context, reqCtx *kvrpcpb.Context, req *coprocessor.Request) (resp *coprocessor.Response, handled bool, err error)
}

// LocalDirectGetReq is a flat, stack-allocatable request for direct local
// synchronous point Get calls bypassing RegionRequestSender and protobuf structs.
type LocalDirectGetReq struct {
	ClusterID              uint64
	RegionID               uint64
	EpochConfVer           uint64
	EpochVersion           uint64
	PeerID                 uint64
	PeerStoreID            uint64
	PeerRole               int32
	MaxExecutionDurationMs uint64
	OverridePriority       uint64
	PenaltyTotalCpuTimeMs  float64
	PenaltyWriteBytes      float64
	TaskID                 uint64
	ResolvedLocks          [4]uint64
	ResolvedLocksLen       uint8
	Priority               int32
	IsolationLevel         int32
	RequestOrigin          int32
	BusyThresholdMs        uint32
	NotFillCache           bool
	RecordTimeStat         bool
	RecordScanStat         bool
	RequestSource          string
	ResourceGroupName      string
	Key                    []byte
	Version                uint64
	NeedCommitTS           bool
}

// LocalDirectGetResp is a flat, stack-allocatable response for direct local
// synchronous point Get calls.
type LocalDirectGetResp struct {
	Value                 []byte
	ValueBuf              []byte
	CommitTS              uint64
	NotFound              bool
	TotalRPCWallTimeNs    uint64
	ProcessWallTimeNs     uint64
	WaitWallTimeNs        uint64
	GetSnapshotNanos      uint64
	TotalVersions         uint64
	ProcessedVersions     uint64
	ProcessedVersionsSize uint64
}

// LocalDirectGetStore is an optional interface implemented by a LocalStore
// that executes point Get directly from flat structs without protobuf wrappers.
type LocalDirectGetStore interface {
	LocalStore
	CallGetDirectSync(ctx context.Context, req *LocalDirectGetReq, resp *LocalDirectGetResp) (handled bool, err error)
}

// LocalDirectPrewriteMutation is a flat mutation for direct local 1PC Prewrite.
type LocalDirectPrewriteMutation struct {
	Op        int32
	Assertion int32
	Key       []byte
	Value     []byte
}

// LocalDirectPrewriteReq is a flat, stack-allocatable request for direct local
// synchronous optimistic 1PC Prewrite calls bypassing RegionRequestSender and
// protobuf structs.
type LocalDirectPrewriteReq struct {
	ClusterID              uint64
	RegionID               uint64
	EpochConfVer           uint64
	EpochVersion           uint64
	PeerID                 uint64
	PeerStoreID            uint64
	PeerRole               int32
	MaxExecutionDurationMs uint64
	OverridePriority       uint64
	PenaltyTotalCpuTimeMs  float64
	PenaltyWriteBytes      float64
	Priority               int32
	RequestOrigin          int32
	SyncLog                bool
	RequestSource          string
	ResourceGroupName      string
	Mutations              [4]LocalDirectPrewriteMutation
	MutationsLen           int
	PrimaryLock            []byte
	StartVersion           uint64
	LockTTL                uint64
	TxnSize                uint64
	MinCommitTS            uint64
	MaxCommitTS            uint64
	ExpectedPrevCommitTS   uint64
	AssertionLevel         int32
	SkipConstraintCheck    bool
	// BeforeSubmit, when non-nil, may be invoked by LocalDirectPrewriteStore
	// once pre-submit admission checks pass and right before submitting the 1PC
	// proposal, running RC precharge and populating penalty/priority fields.
	BeforeSubmit           func() error
}

// RunBeforeSubmit executes BeforeSubmit if set. Defining this as a method
// allows embedded LocalStore implementations across module boundaries to
// invoke pre-submit resource-control admission via an interface check before
// reading OverridePriority / Penalty* and submitting to local Raft.
func (r *LocalDirectPrewriteReq) RunBeforeSubmit() error {
	if r == nil || r.BeforeSubmit == nil {
		return nil
	}
	return r.BeforeSubmit()
}

// LocalDirectPrewriteResp is a flat, stack-allocatable response for direct
// local synchronous optimistic 1PC Prewrite calls.
type LocalDirectPrewriteResp struct {
	OnePcCommitTS         uint64
	HasConflict           bool
	ConflictStartTS       uint64
	ConflictTS            uint64
	ConflictCommitTS      uint64
	ConflictReason        int32
	ConflictKey           []byte
	ConflictPrimary       []byte
	TotalRPCWallTimeNs    uint64
	ProcessWallTimeNs     uint64
	WaitWallTimeNs        uint64
	GetSnapshotNanos      uint64
	TotalVersions         uint64
	ProcessedVersions     uint64
	ProcessedVersionsSize uint64
}

// LocalDirectPrewriteStore is an optional interface implemented by a LocalStore
// that executes optimistic 1PC Prewrite directly from flat structs without
// protobuf wrappers. Returning handled == false (with err == nil) must
// guarantee that nothing was committed.
type LocalDirectPrewriteStore interface {
	LocalStore
	CallPrewriteDirectSync(ctx context.Context, req *LocalDirectPrewriteReq, resp *LocalDirectPrewriteResp) (handled bool, err error)
}

// RecordLocalDirectCmdOK observes local command metrics for a direct fast call.
func RecordLocalDirectCmdOK(cmd tikvrpc.CmdType, elapsed time.Duration) {
	m := getLocalCmdMetric(cmd)
	m.ok.Inc()
	m.dur.Observe(elapsed.Seconds())
}

// RecordLocalDirectCmdErr observes a failed direct local command.
func RecordLocalDirectCmdErr(cmd tikvrpc.CmdType) {
	getLocalCmdMetric(cmd).err.Inc()
}

// RecordLocalDirectCmdFallback observes a direct local command that fell back
// because the local store reported ErrLocalStoreUnavailable.
func RecordLocalDirectCmdFallback(cmd tikvrpc.CmdType) {
	getLocalCmdMetric(cmd).fallback.Inc()
}

// localFeedbackRetry is the wait before asking again when the store has no
// feedback (not ready, or health feedback disabled).
const localFeedbackRetry = 10 * time.Second

func releaseEncodedBatchCmd(req *tikvpb.BatchCommandsRequest_Request) {
	if req == nil {
		return
	}
	if encoded, _ := req.Cmd.(*encodedBatchCmd); encoded != nil && encoded.data != nil {
		globalEncodedMsgDataPool.Put(encoded.data)
		encoded.data = nil
	}
}

// maybeLocalHealthFeedback delivers the local store's health feedback when it
// is due, or at once for an explicit GetHealthFeedback request (as TiKV
// attaches it to the stream for one). One caller at a time fetches it; the
// others return at once.
func (c *RPCClient) maybeLocalHealthFeedback(store LocalStore, cmd tikvrpc.CmdType, resp *tikvrpc.Response) {
	if c == nil || c.option == nil {
		return
	}
	h := c.eventListener.Load()
	if h == nil {
		return
	}
	// For an explicit GetHealthFeedback request, deliver the feedback already
	// attached to the response instead of making a second FFI call.
	if cmd == tikvrpc.CmdGetHealthFeedback && resp != nil {
		if fbResp, ok := resp.Resp.(*kvrpcpb.GetHealthFeedbackResponse); ok {
			if fb := fbResp.GetHealthFeedback(); fb != nil {
				(*h).OnHealthFeedback(fb)
				return
			}
		}
	}
	r, ok := store.(LocalHealthReporter)
	if !ok {
		return
	}
	at := &c.option.localFeedbackAt
	now := time.Now().UnixNano()
	if cmd != tikvrpc.CmdGetHealthFeedback {
		if now < at.Load() {
			return
		}
		if !c.option.localFeedbackInFlight.CompareAndSwap(false, true) {
			return
		}
		defer c.option.localFeedbackInFlight.Store(false)
		now = time.Now().UnixNano()
		if now < at.Load() {
			return
		}
	}
	feedback, interval, err := r.HealthFeedback()
	if err != nil || feedback == nil {
		if cmd != tikvrpc.CmdGetHealthFeedback {
			at.Store(time.Now().UnixNano() + int64(localFeedbackRetry))
		}
		return
	}
	nextDue := time.Now().UnixNano()
	if interval > 0 {
		at.Store(nextDue + int64(interval))
	} else if cmd != tikvrpc.CmdGetHealthFeedback {
		at.Store(nextDue + int64(localFeedbackRetry))
	}
	(*h).OnHealthFeedback(feedback)
}

// SampleLocalHealthFeedback triggers a rate-limited local store health-feedback
// fetch after a direct local request succeeds outside SendRequest.
func (c *RPCClient) SampleLocalHealthFeedback(store LocalStore, cmd tikvrpc.CmdType) {
	if c == nil || c.closed.Load() || store == nil {
		return
	}
	c.maybeLocalHealthFeedback(store, cmd, nil)
}

// localSamplers maps a LocalStore to the RPCClient that last resolved it
// through DirectLocalStore. Direct calls resolve their store through the
// Client chain, which wrappers forward (TiDB's trace injector forwards
// DirectLocalStore but no other tidb-one method), so the same resolution
// reaches the RPCClient that owns the feedback schedule and listener.
var localSamplers sync.Map // LocalStore -> *RPCClient

func (c *RPCClient) rememberLocalSampler(store LocalStore, comparable bool) LocalStore {
	if store == nil {
		return nil
	}
	if c.closed.Load() {
		return nil
	}
	if !comparable {
		if c.closed.Load() {
			return nil
		}
		return store
	}
	if v, ok := localSamplers.Load(store); !ok || v != c {
		localSamplers.Store(store, c)
	}
	if c.closed.Load() {
		c.forgetLocalSamplers()
		return nil
	}
	return store
}

func (c *RPCClient) forgetLocalSamplers() {
	localSamplers.Range(func(k, v any) bool {
		if v == c {
			localSamplers.CompareAndDelete(k, c)
		}
		return true
	})
}

type localHealthFeedbackSampler interface {
	SampleLocalHealthFeedback(LocalStore, tikvrpc.CmdType)
}

// MaybeSampleLocalHealthFeedback triggers rate-limited local health-feedback
// sampling after a direct local request on store succeeds. Standard client-go
// wrappers forward directly to their owning *RPCClient without global map
// collision or hot-path reflection; foreign wrappers that only forward
// DirectLocalStore fall back to localSamplers.
func MaybeSampleLocalHealthFeedback(cli Client, store LocalStore, cmd tikvrpc.CmdType) {
	if cli == nil || store == nil {
		return
	}
	if sampler, ok := cli.(localHealthFeedbackSampler); ok {
		sampler.SampleLocalHealthFeedback(store, cmd)
		return
	}
	if !reflect.TypeOf(store).Comparable() {
		return
	}
	if v, ok := localSamplers.Load(store); ok {
		v.(*RPCClient).SampleLocalHealthFeedback(store, cmd)
	}
}

type localStoreHolder struct {
	store      LocalStore
	comparable bool
}

var defaultLocalStore atomic.Pointer[localStoreHolder]

// SetDefaultLocalStore installs the process-wide local store used by every
// RPCClient that is not created with WithLocalStore. It is meant for embedded
// deployments where exactly one TiKV runs inside the process. Passing nil
// removes it.
func SetDefaultLocalStore(store LocalStore) {
	if store == nil {
		defaultLocalStore.Store(nil)
		return
	}
	defaultLocalStore.Store(&localStoreHolder{
		store:      store,
		comparable: reflect.TypeOf(store).Comparable(),
	})
}

// HasDefaultLocalStore reports whether a process-wide embedded local store is
// registered.
func HasDefaultLocalStore() bool {
	return defaultLocalStore.Load() != nil
}

// GetDefaultLocalStore returns the process-wide embedded local store, or nil.
func GetDefaultLocalStore() LocalStore {
	if h := defaultLocalStore.Load(); h != nil {
		return h.store
	}
	return nil
}

// WithLocalStore sets the in-process store of the client. It overrides the
// process-wide default.
func WithLocalStore(store LocalStore) Opt {
	comparable := store != nil && reflect.TypeOf(store).Comparable()
	return func(c *option) {
		c.localStore = store
		c.localStoreSet = true
		c.localStoreComparable = comparable
	}
}

// DirectLocalStore returns the in-process LocalStore configured on this
// RPCClient, honoring WithLocalStore (including WithLocalStore(nil)) over the
// process-wide default.
func (c *RPCClient) DirectLocalStore() LocalStore {
	if c == nil || c.closed.Load() {
		return nil
	}
	var (
		store      LocalStore
		comparable bool
	)
	if c.option != nil && c.option.localStoreSet {
		store = c.option.localStore
		comparable = c.option.localStoreComparable
	} else if h := defaultLocalStore.Load(); h != nil {
		store = h.store
		comparable = h.comparable
	}
	return c.rememberLocalSampler(store, comparable)
}

// ResolveDirectLocalStore returns the LocalStore bound to cli when cli is a
// standard RPCClient (optionally wrapped by interceptedClient). Arbitrary
// custom or mock Client implementations return nil so direct calls never bypass
// custom transport/mock wrappers.
func ResolveDirectLocalStore(cli Client) LocalStore {
	if provider, ok := cli.(interface{ DirectLocalStore() LocalStore }); ok {
		return provider.DirectLocalStore()
	}
	return nil
}

func (c *RPCClient) localStoreFor(addr string, req *tikvrpc.Request) LocalStore {
	if req.StoreTp != tikvrpc.TiKV || req.ForwardedHost != "" {
		return nil
	}
	var store LocalStore
	if c.option != nil && c.option.localStoreSet {
		store = c.option.localStore
	} else if h := defaultLocalStore.Load(); h != nil {
		store = h.store
	}
	if store == nil || !store.IsLocal(addr, req.Context.GetPeer().GetStoreId()) {
		return nil
	}
	return store
}

const (
	localResultOK          = "ok"
	localResultErr         = "err"
	localResultUnavailable = "fallback"
)

type localCmdMetric struct {
	counterVec *prometheus.CounterVec
	durVec     *prometheus.HistogramVec
	ok         prometheus.Counter
	err        prometheus.Counter
	fallback   prometheus.Counter
	dur        prometheus.Observer
}

var (
	localCmdMetricsFast [64]atomic.Pointer[localCmdMetric]
	localCopCmdMetric   atomic.Pointer[localCmdMetric]
	localCmdMetrics     sync.Map // map[tikvrpc.CmdType]*localCmdMetric
)

func getLocalCmdMetric(cmdType tikvrpc.CmdType) *localCmdMetric {
	counterVec := metrics.TiKVLocalRequestCounter
	durVec := metrics.TiKVLocalRequestDuration
	if cmdType == tikvrpc.CmdCop {
		if m := localCopCmdMetric.Load(); m != nil && m.counterVec == counterVec && m.durVec == durVec {
			return m
		}
	} else if int(cmdType) < len(localCmdMetricsFast) {
		if m := localCmdMetricsFast[cmdType].Load(); m != nil && m.counterVec == counterVec && m.durVec == durVec {
			return m
		}
	}
	if v, ok := localCmdMetrics.Load(cmdType); ok {
		m := v.(*localCmdMetric)
		if m.counterVec == counterVec && m.durVec == durVec {
			if cmdType == tikvrpc.CmdCop {
				localCopCmdMetric.Store(m)
			} else if int(cmdType) < len(localCmdMetricsFast) {
				localCmdMetricsFast[cmdType].Store(m)
			}
			return m
		}
	}
	label := cmdType.String()
	m := &localCmdMetric{
		counterVec: counterVec,
		durVec:     durVec,
		ok:         counterVec.WithLabelValues(label, localResultOK),
		err:        counterVec.WithLabelValues(label, localResultErr),
		fallback:   counterVec.WithLabelValues(label, localResultUnavailable),
		dur:        durVec.WithLabelValues(label),
	}
	localCmdMetrics.Store(cmdType, m)
	if cmdType == tikvrpc.CmdCop {
		localCopCmdMetric.Store(m)
	} else if int(cmdType) < len(localCmdMetricsFast) {
		localCmdMetricsFast[cmdType].Store(m)
	}
	return m
}

// callLocal executes req through the local store. When the store asks for
// fallback, req stays encoded and intact so the caller can send the same
// request through gRPC.
func callLocal(
	ctx context.Context,
	store LocalStore,
	req *tikvpb.BatchCommandsRequest_Request,
	cmdType tikvrpc.CmdType,
	timeout time.Duration,
) (resp *tikvpb.BatchCommandsResponse_Response, fallback bool, err error) {
	if err = encodeRequestCmd(req); err != nil {
		return nil, false, err
	}
	var payload []byte
	encoded, _ := req.Cmd.(*encodedBatchCmd)
	if encoded != nil {
		payload = *encoded.data
	}
	start := time.Now()
	resp = &tikvpb.BatchCommandsResponse_Response{}
	err = store.Call(ctx, payload, resp, timeout)
	m := getLocalCmdMetric(cmdType)
	if errors.Is(err, ErrLocalStoreUnavailable) {
		m.fallback.Inc()
		return nil, true, nil
	}
	if encoded != nil {
		globalEncodedMsgDataPool.Put(encoded.data)
		encoded.data = nil
	}
	if err != nil {
		m.err.Inc()
		return nil, false, err
	}
	m.ok.Inc()
	m.dur.Observe(time.Since(start).Seconds())
	return resp, false, nil
}

// sendLocalRequest is the synchronous counterpart of sendBatchRequest.
func sendLocalRequest(
	ctx context.Context,
	store LocalStore,
	req *tikvpb.BatchCommandsRequest_Request,
	cmdType tikvrpc.CmdType,
	timeout time.Duration,
) (*tikvrpc.Response, bool, error) {
	resp, fallback, err := callLocal(ctx, store, req, cmdType, timeout)
	if fallback || err != nil {
		return nil, fallback, err
	}
	r, err := tikvrpc.FromBatchCommandsResponse(resp)
	return r, false, err
}

type localFastStatus uint8

const (
	localFastMiss localFastStatus = iota
	localFastHandled
	localFastFallbackGRPC
)

// sendRequestLocalFast tries the zero-protobuf synchronous C ABI before
// tikvrpc.AttachContext allocates a context copy on the request. Note that
// req.<SubReq>.Context is not populated when handled synchronously on this path.
func (c *RPCClient) sendRequestLocalFast(
	ctx context.Context,
	spanRPC opentracing.Span,
	addr string,
	req *tikvrpc.Request,
	timeout time.Duration,
	hasTimeout bool,
	traceRegionStarted bool,
) (resp *tikvrpc.Response, status localFastStatus, err error) {
	return c.sendRequestLocalFastWithMode(ctx, spanRPC, addr, req, timeout, hasTimeout, traceRegionStarted, false)
}

func (c *RPCClient) sendRequestLocalFastWithMode(
	ctx context.Context,
	spanRPC opentracing.Span,
	addr string,
	req *tikvrpc.Request,
	timeout time.Duration,
	hasTimeout bool,
	traceRegionStarted bool,
	deferPostActions bool,
) (resp *tikvrpc.Response, status localFastStatus, err error) {
	switch req.Type {
	case tikvrpc.CmdGet, tikvrpc.CmdBatchGet, tikvrpc.CmdPessimisticLock, tikvrpc.CmdCop:
	default:
		return nil, localFastMiss, nil
	}
	store := c.localStoreFor(addr, req)
	if store == nil {
		return nil, localFastMiss, nil
	}
	if c.closed.Load() {
		return nil, localFastHandled, errors.Errorf("rpcClient is closed")
	}
	if hasTimeout && timeout <= 0 {
		getLocalCmdMetric(req.Type).err.Inc()
		return nil, localFastHandled, errors.WithStack(context.DeadlineExceeded)
	}
	var (
		copFast LocalFastCopSyncStore
		fast    LocalFastSyncStore
	)
	switch req.Type {
	case tikvrpc.CmdCop:
		var ok bool
		copFast, ok = store.(LocalFastCopSyncStore)
		if !ok {
			return nil, localFastMiss, nil
		}
	default:
		var ok bool
		fast, ok = store.(LocalFastSyncStore)
		if !ok {
			return nil, localFastMiss, nil
		}
	}
	if err = ctx.Err(); err != nil {
		getLocalCmdMetric(req.Type).err.Inc()
		return nil, localFastHandled, errors.WithStack(err)
	}
	effectiveTimeout := timeout
	if deadline, ok := ctx.Deadline(); ok {
		rem := time.Until(deadline)
		if rem <= 0 {
			getLocalCmdMetric(req.Type).err.Inc()
			return nil, localFastHandled, errors.WithStack(context.DeadlineExceeded)
		}
		if !hasTimeout || rem < effectiveTimeout {
			effectiveTimeout = rem
			hasTimeout = true
		}
	}
	if req.Type == tikvrpc.CmdGet && consumeSkipOnceLocalFastGet(ctx) {
		return nil, localFastMiss, nil
	}
	if req.Context.RequestOrigin == kvrpcpb.RequestOrigin_RequestOriginUnknown {
		req.Context.RequestOrigin = tikvrpc.GetDefaultRequestOrigin()
	}
	reqCtx := &req.Context
	var reqCtxCopy kvrpcpb.Context
	if hasTimeout {
		timeoutMs := uint64((effectiveTimeout + time.Millisecond - 1) / time.Millisecond)
		if timeoutMs == 0 {
			timeoutMs = 1
		}
		if reqCtx.MaxExecutionDurationMs == 0 || timeoutMs < reqCtx.MaxExecutionDurationMs {
			reqCtxCopy = *reqCtx
			reqCtxCopy.MaxExecutionDurationMs = timeoutMs
			reqCtx = &reqCtxCopy
		}
	}
	if !traceRegionStarted && trace.IsEnabled() {
		defer trace.StartRegion(ctx, req.Type.String()).End()
	}
	start := time.Now()
	var (
		rpcResp *tikvrpc.Response
		handled bool
	)
	switch req.Type {
	case tikvrpc.CmdCop:
		var copResp *coprocessor.Response
		copResp, handled, err = copFast.CallCopSync(ctx, reqCtx, req.Cop())
		if err == nil && handled {
			if copResp == nil {
				err = errors.WithStack(tikverr.ErrBodyMissing)
			} else {
				rpcResp = &tikvrpc.Response{Resp: copResp}
			}
		}
	case tikvrpc.CmdGet:
		var getResp *kvrpcpb.GetResponse
		getResp, handled, err = fast.CallGetSync(ctx, reqCtx, req.Get())
		if err == nil && handled {
			if getResp == nil {
				err = errors.WithStack(tikverr.ErrBodyMissing)
			} else {
				rpcResp = &tikvrpc.Response{Resp: getResp}
			}
		}
	case tikvrpc.CmdBatchGet:
		var bgResp *kvrpcpb.BatchGetResponse
		bgResp, handled, err = fast.CallBatchGetSync(ctx, reqCtx, req.BatchGet())
		if err == nil && handled {
			if bgResp == nil {
				err = errors.WithStack(tikverr.ErrBodyMissing)
			} else {
				rpcResp = &tikvrpc.Response{Resp: bgResp}
			}
		}
	case tikvrpc.CmdPessimisticLock:
		var lockResp *kvrpcpb.PessimisticLockResponse
		lockResp, handled, err = fast.CallPessimisticLockSync(ctx, reqCtx, req.PessimisticLock())
		if err == nil && handled {
			if lockResp == nil {
				err = errors.WithStack(tikverr.ErrBodyMissing)
			} else {
				rpcResp = &tikvrpc.Response{Resp: lockResp}
			}
		}
	}
	if err != nil {
		m := getLocalCmdMetric(req.Type)
		if errors.Is(err, ErrLocalStoreUnavailable) {
			m.fallback.Inc()
			return nil, localFastFallbackGRPC, nil
		}
		m.err.Inc()
		return nil, localFastHandled, err
	}
	if !handled {
		return nil, localFastMiss, nil
	}
	m := getLocalCmdMetric(req.Type)
	c.maybeLocalHealthFeedback(store, req.Type, rpcResp)
	m.ok.Inc()
	m.dur.Observe(time.Since(start).Seconds())
	if !deferPostActions {
		if rpcResp != nil && !resourcecontrol.ShouldBypass(req) {
			collectRUV2FromExecDetails(ctx, rpcResp.GetExecDetailsV2())
		}
		if spanRPC != nil && util.TraceExecDetailsEnabled(ctx) {
			if si := buildSpanInfoFromResp(rpcResp); si != nil {
				si.addTo(spanRPC, start)
			}
		}
	}
	return rpcResp, localFastHandled, nil
}

// sendRequestLocal serves req from the in-process store. ok is false when
// addr is not local or the store asked for fallback; the caller then sends req
// through gRPC.
//
// It runs before RPCClient.getConnPool: local requests never use the batch
// connection, so under any load its idle detector marks the pool idle every
// idleTimeout, and getConnPool then fails with "rpcClient is idle" until the
// pool is recycled. A failed primary commit is reported as undetermined and
// TiDB closes the client connection.
func (c *RPCClient) sendRequestLocal(
	ctx context.Context,
	spanRPC opentracing.Span,
	addr string,
	req *tikvrpc.Request,
	timeout time.Duration,
) (resp *tikvrpc.Response, ok bool, err error) {
	store := c.localStoreFor(addr, req)
	if store == nil {
		return nil, false, nil
	}
	if c.closed.Load() {
		return nil, true, errors.Errorf("rpcClient is closed")
	}
	if trace.IsEnabled() {
		defer trace.StartRegion(ctx, req.Type.String()).End()
	}
	var start time.Time
	needSpanInfo := spanRPC != nil && util.TraceExecDetailsEnabled(ctx)
	batchReq := req.ToBatchCommandsRequest()
	if batchReq == nil {
		return nil, false, nil
	}
	if needSpanInfo {
		start = time.Now()
	}
	resp, fallback, err := sendLocalRequest(ctx, store, batchReq, req.Type, timeout)
	if fallback {
		// RPCClient.sendRequest builds a fresh BatchCommandsRequest for gRPC,
		// so return our pooled encoding buffer before falling back.
		releaseEncodedBatchCmd(batchReq)
		return nil, false, nil
	}
	if err == nil {
		c.maybeLocalHealthFeedback(store, req.Type, resp)
	}
	if resp != nil && !resourcecontrol.ShouldBypass(req) {
		collectRUV2FromExecDetails(ctx, resp.GetExecDetailsV2())
	}
	if needSpanInfo {
		if si := buildSpanInfoFromResp(resp); si != nil {
			si.addTo(spanRPC, start)
		}
	}
	return resp, true, err
}

// sendRequestAsyncLocal is the asynchronous counterpart of sendRequestLocal:
// it reports false when addr is not local. Otherwise it serves the request on
// a new goroutine and, if the store asks for fallback, queues it on the gRPC
// batch connection. The callback mirrors the one in SendRequestAsync without
// the gRPC request metrics.
func (c *RPCClient) sendRequestAsyncLocal(
	ctx context.Context,
	addr string,
	req *tikvrpc.Request,
	batchReq *tikvpb.BatchCommandsRequest_Request,
	cb async.Callback[*tikvrpc.Response],
	regionRPC *trace.Region,
	spanRPC opentracing.Span,
	useCodec bool,
) bool {
	store := c.localStoreFor(addr, req)
	if store == nil {
		return false
	}
	var (
		traceMu       sync.Mutex
		traceFinished bool
		traceOnce     sync.Once
	)
	finishTraceLocked := func() {
		traceFinished = true
		traceOnce.Do(func() {
			if spanRPC != nil {
				spanRPC.Finish()
			}
			if regionRPC != nil {
				regionRPC.End()
			}
		})
	}
	finishTrace := func() {
		traceMu.Lock()
		finishTraceLocked()
		traceMu.Unlock()
	}
	finishTraceWithResp := func(resp *tikvrpc.Response, baseTime time.Time) {
		traceMu.Lock()
		if !traceFinished && spanRPC != nil && resp != nil && util.TraceExecDetailsEnabled(ctx) {
			if si := buildSpanInfoFromResp(resp); si != nil {
				si.addTo(spanRPC, baseTime)
			}
		}
		finishTraceLocked()
		traceMu.Unlock()
	}
	if c.closed.Load() {
		finishTrace()
		invokeOrScheduleCallback(cb, nil, errors.Errorf("rpcClient is closed"))
		return true
	}
	attemptDeadline, hasDeadline := computeAttemptDeadline(ctx, 0, false)
	if _, budgetErr := remainingAttemptBudget(ctx, attemptDeadline, hasDeadline); budgetErr != nil {
		getLocalCmdMetric(req.Type).err.Inc()
		finishTrace()
		invokeOrScheduleCallback(cb, nil, budgetErr)
		return true
	}
	if err := encodeRequestCmd(batchReq); err != nil {
		finishTrace()
		invokeOrScheduleCallback(cb, nil, err)
		return true
	}
	reqCopy := *req
	// A canceled caller may return and retry with the same *req while this
	// worker or its gRPC fallback is still reading reqCopy, even without a
	// deadline: always give the request a private copy.
	ownLocalAsyncPayload(&reqCopy)
	reqType := reqCopy.Type
	storeID := reqCopy.Context.GetPeer().GetStoreId()
	bypassRC := resourcecontrol.ShouldBypass(&reqCopy)
	entry := &batchCommandsEntry{
		ctx:           ctx,
		req:           batchReq,
		cb:            cb,
		forwardedHost: reqCopy.ForwardedHost,
		pri:           reqCopy.GetResourceControlContext().GetOverridePriority(),
		reqArriveAt:   time.Now(),
	}
	var (
		done            atomic.Bool
		stopFn          atomic.Pointer[func() bool]
		fallbackPool    atomic.Pointer[connPool]
		fallbackMetrics atomic.Pointer[storeMetrics]
	)
	stopCancelWatch := func() {
		done.Store(true)
		if s := stopFn.Load(); s != nil {
			(*s)()
		}
	}
	entry.cb.Inject(func(resp *tikvrpc.Response, err error) (*tikvrpc.Response, error) {
		stopCancelWatch()
		if sm := fallbackMetrics.Load(); sm != nil {
			elapsed := time.Since(entry.reqArriveAt)
			observeBatchRequestCompletion(entry, err)
			sm.updateRPCMetrics(&reqCopy, resp, elapsed)
		}
		if resp != nil && !bypassRC {
			collectRUV2FromExecDetails(ctx, resp.GetExecDetailsV2())
		}
		finishTraceWithResp(resp, entry.reqArriveAt)
		if useCodec && err == nil {
			resp, err = c.option.codec.DecodeResponse(&reqCopy, resp)
		}
		if pool := fallbackPool.Load(); pool != nil {
			err = WrapErrConn(err, pool)
		}
		return resp, err
	})
	releaseHold := acquireAsyncTransportHold(ctx)
	stop := context.AfterFunc(ctx, func() {
		atomic.StoreInt32(&entry.canceled, 1)
		finishTrace()
		entry.error(ctx.Err())
	})
	stopFn.Store(&stop)
	if done.Load() {
		stop()
	}
	attempt := &localAsyncAttempt{
		client:          c,
		addr:            addr,
		storeID:         storeID,
		reqCopy:         &reqCopy,
		entry:           entry,
		attemptDeadline: attemptDeadline,
		hasDeadline:     hasDeadline,
		fallbackPool:    &fallbackPool,
		fallbackMetrics: &fallbackMetrics,
		stopCancelWatch: stopCancelWatch,
		finishTrace:     finishTrace,
		releaseHold:     releaseHold,
	}
	task := localAsyncTask{
		cancel: attempt.fail,
		run: func() {
			defer attempt.releaseOnce()
			if attempt.abortIfCanceled() {
				return
			}
			rem1, budgetErr := attempt.remainingBudget()
			if budgetErr != nil {
				getLocalCmdMetric(reqType).err.Inc()
				attempt.fail(budgetErr)
				return
			}
			resp, fallback, err := callLocal(entry.ctx, store, entry.req, reqType, rem1)
			if fallback {
				attempt.fallbackToGRPC()
				return
			}
			attempt.completeLocalCall()
			if entry.isCanceled() {
				finishTrace()
				return
			}
			if err != nil {
				entry.error(err)
				return
			}
			rpcResp, decodeErr := tikvrpc.FromBatchCommandsResponse(resp)
			if decodeErr != nil {
				entry.error(decodeErr)
				return
			}
			c.maybeLocalHealthFeedback(store, reqType, rpcResp)
			invokeOrScheduleCallback(entry.cb, rpcResp, nil)
		},
	}
	if submitErr := c.getLocalAsyncPool().submit(ctx, task); submitErr != nil {
		attempt.fail(submitErr)
	}
	return true
}

func invokeOrScheduleCallback(cb async.Callback[*tikvrpc.Response], resp *tikvrpc.Response, err error) {
	if cb.Executor() != nil {
		cb.Schedule(resp, err)
	} else {
		cb.Invoke(resp, err)
	}
}

// localAsyncAttempt centralizes attempt deadline enforcement, pooled encoding
// buffer cleanup, cancel-watcher / trace / transport-hold lifecycle, and
// post-pool wire budget re-encoding for an asynchronous local-store send and
// its gRPC fallback path.
type localAsyncAttempt struct {
	client          *RPCClient
	addr            string
	storeID         uint64
	reqCopy         *tikvrpc.Request
	entry           *batchCommandsEntry
	attemptDeadline time.Time
	hasDeadline     bool
	fallbackPool    *atomic.Pointer[connPool]
	fallbackMetrics *atomic.Pointer[storeMetrics]
	stopCancelWatch func()
	finishTrace     func()
	releaseHold     func()
	holdOnce        sync.Once
}

func (a *localAsyncAttempt) releaseOnce() {
	if a.releaseHold != nil {
		a.holdOnce.Do(a.releaseHold)
	}
}

func (a *localAsyncAttempt) completeLocalCall() {
	a.stopCancelWatch()
	a.releaseOnce()
}

func (a *localAsyncAttempt) remainingBudget() (time.Duration, error) {
	return remainingAttemptBudget(a.entry.ctx, a.attemptDeadline, a.hasDeadline)
}

func (a *localAsyncAttempt) abortIfCanceled() bool {
	if !a.entry.isCanceled() {
		return false
	}
	releaseEncodedBatchCmd(a.entry.req)
	a.stopCancelWatch()
	a.finishTrace()
	a.releaseOnce()
	return true
}

func (a *localAsyncAttempt) fail(err error) {
	releaseEncodedBatchCmd(a.entry.req)
	a.stopCancelWatch()
	a.finishTrace()
	a.releaseOnce()
	if !a.entry.isCanceled() {
		a.entry.error(err)
	}
}

func isBatchCmdEncoded(req *tikvpb.BatchCommandsRequest_Request) bool {
	if req == nil {
		return false
	}
	enc, ok := req.Cmd.(*encodedBatchCmd)
	return ok && enc != nil && enc.data != nil
}

// fallbackToGRPC acquires the gRPC batch connection pool first and then
// recomputes the remaining attempt budget so time spent waiting on the
// client/pool lock is deducted from the MaxExecutionDurationMs encoded onto the
// wire, without mutating the caller's original request Context.
func (a *localAsyncAttempt) fallbackToGRPC() {
	if a.abortIfCanceled() {
		return
	}
	connPool, err := a.client.getConnPool(a.addr, true)
	if err != nil {
		a.fail(err)
		return
	}
	if a.abortIfCanceled() {
		return
	}
	remPostPool, budgetErr := a.remainingBudget()
	if budgetErr != nil {
		a.fail(budgetErr)
		return
	}
	if a.hasDeadline || !isBatchCmdEncoded(a.entry.req) {
		releaseEncodedBatchCmd(a.entry.req)
		if a.hasDeadline || a.entry.req == nil {
			attachContextWithBudget(a.reqCopy, remPostPool, a.hasDeadline)
			batchReq := a.reqCopy.ToBatchCommandsRequest()
			if batchReq == nil {
				a.fail(errors.New("unsupported request type: " + a.reqCopy.Type.String()))
				return
			}
			a.entry.req = batchReq
		}
		if encErr := encodeRequestCmd(a.entry.req); encErr != nil {
			a.fail(encErr)
			return
		}
	}
	if _, postEncErr := a.remainingBudget(); postEncErr != nil {
		a.fail(postEncErr)
		return
	}
	a.client.queueBatchEntryToPool(connPool, a.storeID, a.entry, a.fallbackPool, a.fallbackMetrics)
}

func (c *RPCClient) queueBatchEntryToPool(
	connPool *connPool,
	storeID uint64,
	entry *batchCommandsEntry,
	fallbackPool *atomic.Pointer[connPool],
	smPtr *atomic.Pointer[storeMetrics],
) {
	sm := connPool.getStoreMetrics(storeID)
	entry.batchRequestMetrics = sm.batchReqStage
	smPtr.Store(sm)
	fallbackPool.Store(connPool)
	select {
	case connPool.batchConn.batchCommandsCh <- entry:
	case <-entry.ctx.Done():
		releaseEncodedBatchCmd(entry.req)
	case <-connPool.batchConn.closed:
		releaseEncodedBatchCmd(entry.req)
		entry.error(errors.New("batchConn closed"))
	}
}
