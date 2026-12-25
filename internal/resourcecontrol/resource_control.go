// Copyright 2023 TiKV Authors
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

package resourcecontrol

import (
	"strings"
	"time"

	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/pd/client/resource_group/controller"
)

// RequestInfo contains information about a request that is able to calculate the RU cost
// before the request is sent. Specifically, the write bytes RU cost of a write request
// could be calculated by its key size to write.
type RequestInfo struct {
	// writeBytes is the actual write size if the request is a write request,
	// or -1 if it's a read request.
	writeBytes    int64
	storeID       uint64
	replicaNumber int64
	requestSize   uint64
	accessType    controller.AccessLocationType
	// predictedReadBytes is an optional caller-supplied read-bytes
	// estimate. The PD controller decides whether to use it for paging
	// accounting based on request type; non-cop hints may be ignored.
	predictedReadBytes uint64
	// isCop is true when the underlying tikvrpc.Request targets the
	// coprocessor endpoint (CmdCop / CmdCopStream). PD uses this to
	// scope paging_* metrics to coprocessor reads only.
	isCop bool
	// bypass indicates whether the request should be bypassed.
	// some internal request should be bypassed, such as Privilege request.
	bypass bool
}

// NewRequestInfo builds request information from precomputed resource-control fields.
func NewRequestInfo(writeBytes int64, storeID uint64, replicaNumber int64, bypass bool) *RequestInfo {
	return &RequestInfo{
		writeBytes:    writeBytes,
		storeID:       storeID,
		replicaNumber: replicaNumber,
		bypass:        bypass,
	}
}

func toPDAccessLocationType(accessType kv.AccessLocationType) controller.AccessLocationType {
	switch accessType {
	case kv.AccessLocalZone:
		return controller.AccessLocalZone
	case kv.AccessCrossZone:
		return controller.AccessCrossZone
	default:
		return controller.AccessUnknown
	}
}

// reqTypeAnalyze is the type of analyze coprocessor request.
// ref: https://github.com/pingcap/tidb/blob/ee4eac2ccb83e1ea653b8131d9a43495019cb5ac/pkg/kv/kv.go#L340
const reqTypeAnalyze = 104

// ShouldBypass reports whether req bypasses resource control accounting
// without constructing a full RequestInfo or computing request sizes.
func ShouldBypass(req *tikvrpc.Request) bool {
	return shouldBypass(req)
}

// ShouldBypassSource reports whether a non-coprocessor request with the given
// requestSource bypasses resource control accounting.
func ShouldBypassSource(requestSource string) bool {
	if len(requestSource) == 0 {
		return false
	}
	return strings.Contains(requestSource, util.InternalRequestPrefix+util.InternalTxnOthers)
}

// InitDirectReadRequestInfo populates info for a direct local point Get.
func InitDirectReadRequestInfo(info *RequestInfo, storeID, requestSize uint64, requestSource string, accessLocation kv.AccessLocationType) {
	*info = RequestInfo{
		writeBytes:  -1,
		storeID:     storeID,
		requestSize: requestSize,
		accessType:  toPDAccessLocationType(accessLocation),
		bypass:      ShouldBypassSource(requestSource),
	}
}

// ComputePrewriteMetrics computes the exact resource-control writeBytes and
// protobuf requestSize for a PrewriteRequest so direct 1PC prewrite and
// protobuf prewrite share a single accounting formula (including PrimaryLock,
// all Mutations, and async-commit Secondaries).
func ComputePrewriteMetrics(r *kvrpcpb.PrewriteRequest) (writeBytes int64, requestSize uint64) {
	if r == nil {
		return 0, 0
	}
	for _, m := range r.Mutations {
		writeBytes += int64(len(m.Key)) + int64(len(m.Value))
	}
	writeBytes += int64(len(r.PrimaryLock))
	for _, l := range r.Secondaries {
		writeBytes += int64(len(l))
	}
	return writeBytes, uint64(r.Size())
}

// CloneRequestInfoWithWriteBytes returns a shallow copy of src with writeBytes
// overridden for positive delta precharge settlement on split/mixed fallback batches.
func CloneRequestInfoWithWriteBytes(src *RequestInfo, writeBytes int64) *RequestInfo {
	if src == nil {
		return nil
	}
	cp := *src
	cp.writeBytes = writeBytes
	return &cp
}

// CloneRequestInfoWithCrossAZDelta returns a shallow copy of src with
// writeBytes, requestSize, and accessType overridden for cross-AZ traffic or
// store-penalty synchronization without double-charging write bytes.
func CloneRequestInfoWithCrossAZDelta(
	src *RequestInfo,
	writeBytes int64,
	requestSize uint64,
	accessType controller.AccessLocationType,
) *RequestInfo {
	if src == nil {
		return nil
	}
	cp := *src
	cp.writeBytes = writeBytes
	cp.requestSize = requestSize
	cp.accessType = accessType
	return &cp
}

// CloneRequestInfoWithReplicaAndCrossAZDelta returns a shallow copy of src with
// writeBytes, replicaNumber, requestSize, and accessType overridden for
// cumulative multi-RPC fallback reconciliation across placement changes.
func CloneRequestInfoWithReplicaAndCrossAZDelta(
	src *RequestInfo,
	writeBytes, replicaNumber int64,
	requestSize uint64,
	accessType controller.AccessLocationType,
) *RequestInfo {
	if src == nil {
		return nil
	}
	cp := *src
	cp.writeBytes = writeBytes
	cp.replicaNumber = replicaNumber
	cp.requestSize = requestSize
	cp.accessType = accessType
	return &cp
}

// CloneRequestInfoForCrossAZResponse returns a shallow copy of src marked as
// AccessCrossZone so OnResponseWait settles unpaid pre-request cross-AZ traffic
// bytes through ResponseInfo.ResponseSize() without double-counting them in
// PD's per-store penalty counter (which adds BeforeKVRequest(respReqInfo) to
// AfterKVRequest(respReqInfo, respInfo)).
func CloneRequestInfoForCrossAZResponse(src *RequestInfo, extraCrossAZBytes uint64) *RequestInfo {
	if src == nil {
		return nil
	}
	cp := *src
	if src.accessType == controller.AccessCrossZone && src.requestSize > extraCrossAZBytes {
		cp.requestSize = src.requestSize - extraCrossAZBytes
	} else {
		cp.requestSize = 0
	}
	cp.accessType = controller.AccessCrossZone
	return &cp
}

// MakeCrossAZRequestOnlySettlement constructs a zero-RU, cross-AZ-traffic-only
// (RequestInfo, ResponseInfo) pair so unpaid pre-request cross-AZ bytes from a
// skipped OnRequestWait are settled via OnResponseWait even when transport
// returns a nil response after receiving the request.
func MakeCrossAZRequestOnlySettlement(src *RequestInfo, extraBytes uint64) (*RequestInfo, *ResponseInfo) {
	if src == nil {
		return nil, nil
	}
	cp := *src
	cp.requestSize = 0
	cp.predictedReadBytes = 0
	cp.isCop = false
	if cp.IsWrite() {
		cp.writeBytes = 0
		cp.replicaNumber = 1
	}
	cp.accessType = controller.AccessCrossZone
	return &cp, &ResponseInfo{respSize: extraBytes}
}

// WithExtraCrossAZResponseSize returns a copy of src whose ResponseSize()
// carries extraBytes of unpaid pre-request cross-AZ traffic (plus src's own
// cross-zone response size when keepBaseRespSize is true), without mutating
// src or the package-global emptyResponseInfo singleton.
func WithExtraCrossAZResponseSize(src *ResponseInfo, extraBytes uint64, keepBaseRespSize bool) *ResponseInfo {
	var cp ResponseInfo
	if src != nil {
		cp = *src
	}
	if keepBaseRespSize {
		cp.respSize += extraBytes
	} else {
		cp.respSize = extraBytes
	}
	return &cp
}

// InitDirectWriteRequestInfo populates info for a direct local 1PC Prewrite.
func InitDirectWriteRequestInfo(info *RequestInfo, storeID uint64, writeBytes, replicaNumber int64, requestSize uint64, requestSource string, accessLocation kv.AccessLocationType) {
	*info = RequestInfo{
		writeBytes:    writeBytes,
		storeID:       storeID,
		replicaNumber: replicaNumber,
		requestSize:   requestSize,
		accessType:    toPDAccessLocationType(accessLocation),
		bypass:        ShouldBypassSource(requestSource),
	}
}

// InitDirectResponseInfo populates info for a direct local point Get response.
func InitDirectResponseInfo(info *ResponseInfo, readBytes uint64, kvCPU time.Duration, respSize uint64) {
	*info = ResponseInfo{
		readBytes: readBytes,
		kvCPU:     kvCPU,
		respSize:  respSize,
	}
}

func shouldBypass(req *tikvrpc.Request) bool {
	if req == nil {
		return false
	}
	requestSource := req.GetRequestSource()
	if len(requestSource) == 0 {
		return false
	}
	// Check both coprocessor request type and the request source to ensure the request is an internal analyze request.
	// Internal analyze request may consume a lot of resources, bypass it to avoid affecting the user experience.
	// This bypass currently only works with NextGen.
	if config.NextGen && strings.Contains(requestSource, util.InternalTxnStats) {
		var tp int64
		switch req.Type {
		case tikvrpc.CmdBatchCop:
			tp = req.BatchCop().GetTp()
		case tikvrpc.CmdCop, tikvrpc.CmdCopStream:
			tp = req.Cop().GetTp()
		}
		if tp == reqTypeAnalyze {
			return true
		}
	}
	// Some internal requests should be bypassed, which may affect the user experience.
	// For example, the `alter user password` request completely bypasses resource control.
	// Although it does not consume many resources, it can still impact the user experience.
	return strings.Contains(requestSource, util.InternalRequestPrefix+util.InternalTxnOthers)
}

// MakeRequestInfo extracts the relevant information from a BatchRequest.
func MakeRequestInfo(req *tikvrpc.Request) *RequestInfo {
	bypass := shouldBypass(req)
	storeID := req.Context.GetPeer().GetStoreId()
	if !req.IsTxnWriteRequest() && !req.IsRawWriteRequest() {
		return &RequestInfo{
			writeBytes:         -1,
			storeID:            storeID,
			bypass:             bypass,
			requestSize:        uint64(req.GetSize()),
			accessType:         toPDAccessLocationType(req.AccessLocation),
			predictedReadBytes: req.PredictedReadBytes,
			isCop:              isCopRequest(req),
		}
	}

	var (
		writeBytes int64
		reqSize    uint64
		hasReqSize bool
	)
	switch r := req.Req.(type) {
	case *kvrpcpb.PrewriteRequest:
		writeBytes, reqSize = ComputePrewriteMetrics(r)
		hasReqSize = true
	case *kvrpcpb.CommitRequest:
		for _, k := range r.Keys {
			writeBytes += int64(len(k))
		}
	}
	if !hasReqSize {
		reqSize = uint64(req.GetSize())
	}
	return &RequestInfo{
		writeBytes:    writeBytes,
		storeID:       storeID,
		replicaNumber: req.ReplicaNumber,
		bypass:        bypass,
		requestSize:   reqSize,
		accessType:    toPDAccessLocationType(req.AccessLocation),
	}
}

// IsWrite returns whether the request is a write request.
func (req *RequestInfo) IsWrite() bool {
	return req.writeBytes > -1
}

// WriteBytes returns the actual write size of the request,
// -1 will be returned if it's not a write request.
func (req *RequestInfo) WriteBytes() uint64 {
	if req.writeBytes > 0 {
		return uint64(req.writeBytes)
	}
	return 0
}

func (req *RequestInfo) ReplicaNumber() int64 {
	return req.replicaNumber
}

// Bypass returns whether the request should be bypassed.
func (req *RequestInfo) Bypass() bool {
	return req.bypass
}

func (req *RequestInfo) StoreID() uint64 {
	return req.storeID
}

func (req *RequestInfo) RequestSize() uint64 {
	return req.requestSize
}

func (req *RequestInfo) AccessLocationType() controller.AccessLocationType {
	return req.accessType
}

// PredictedReadBytes implements PD's controller.RequestInfo interface,
// supplying the read-bytes hint. The PD controller decides whether the hint is
// eligible for paging accounting based on the request type.
func (req *RequestInfo) PredictedReadBytes() uint64 {
	return req.predictedReadBytes
}

// IsCop implements PD's controller.RequestInfo interface. It reports whether
// the underlying tikvrpc.Request targets the coprocessor endpoint, so that
// PD can scope paging_* metrics to coprocessor reads and ignore point gets,
// batch gets, scans, and other bounded-size reads that share the same RC
// interceptor path.
func (req *RequestInfo) IsCop() bool {
	return req.isCop
}

// isCopRequest reports whether req is a coprocessor read RPC.
func isCopRequest(req *tikvrpc.Request) bool {
	return req.Type == tikvrpc.CmdCop || req.Type == tikvrpc.CmdCopStream
}

// ResponseInfo contains information about a response that is able to calculate the RU cost
// after the response is received. Specifically, the read bytes RU cost of a read request
// could be calculated by its response size, and the KV CPU time RU cost of a request could
// be calculated by its execution details info.
type ResponseInfo struct {
	readBytes uint64
	kvCPU     time.Duration
	respSize  uint64
}

var emptyResponseInfo ResponseInfo

// MakeResponseInfo extracts the relevant information from a BatchResponse.
func MakeResponseInfo(resp *tikvrpc.Response) *ResponseInfo {
	if resp.Resp == nil {
		return &emptyResponseInfo
	}
	// Parse the response to extract the info.
	var (
		readBytes        uint64
		detailsV2        *kvrpcpb.ExecDetailsV2
		details          *kvrpcpb.ExecDetails
		batchedReadBytes uint64
		batchedKVCPU     time.Duration
	)
	switch r := resp.Resp.(type) {
	case *coprocessor.Response:
		detailsV2 = r.GetExecDetailsV2()
		details = r.GetExecDetails()
		readBytes = uint64(r.Data.Size())
		// A batched coprocessor request answers several tasks in one response.
		// Each nested response carries execution details that are not included
		// in the top-level details, so account for every nested task.
		for _, batchResp := range r.GetBatchResponses() {
			batchDetailsV2 := batchResp.GetExecDetailsV2()
			batchReadBytes := uint64(batchResp.Data.Size())
			if scanDetail := batchDetailsV2.GetScanDetailV2(); scanDetail != nil {
				batchReadBytes = scanDetailReadBytes(scanDetail)
			}
			batchedReadBytes += batchReadBytes
			batchedKVCPU += getKVCPU(batchDetailsV2, nil)
		}
	case *tikvrpc.CopStreamResponse:
		// Streaming request returns `io.EOF``, so the first `CopStreamResponse.Response`` may be nil.
		if r.Response != nil {
			detailsV2 = r.GetExecDetailsV2()
			details = r.GetExecDetails()
		}
		readBytes = uint64(r.Data.Size())
	case *kvrpcpb.GetResponse:
		detailsV2 = r.GetExecDetailsV2()
	case *kvrpcpb.BatchGetResponse:
		detailsV2 = r.GetExecDetailsV2()
	case *kvrpcpb.ScanResponse:
		// TODO: using a more accurate size rather than using the whole response size as the read bytes.
		readBytes = uint64(r.Size())
	default:
		return &emptyResponseInfo
	}
	// Try to get read bytes from the `detailsV2`.
	// TODO: clarify whether we should count the underlying storage engine read bytes or not.
	if scanDetail := detailsV2.GetScanDetailV2(); scanDetail != nil {
		readBytes = scanDetailReadBytes(scanDetail)
	}
	// Get the KV CPU time in milliseconds from the execution time details.
	kvCPU := getKVCPU(detailsV2, details)
	return &ResponseInfo{
		readBytes: readBytes + batchedReadBytes,
		kvCPU:     kvCPU + batchedKVCPU,
		respSize:  uint64(resp.GetSize()),
	}
}

// scanDetailReadBytes returns the read bytes a scan detail accounts for.
func scanDetailReadBytes(scanDetail *kvrpcpb.ScanDetailV2) uint64 {
	if config.NextGen {
		// Using the total versions size as the read bytes, which includes not
		// only processed versions size, but also skipped MVCC versions size.
		// It can reflect the actual read bytes more accurately, especially for
		// the request with a large number of MVCC versions.
		//
		// For compatibility with older versions of TiKV, if the
		// processed versions size is greater than the total versions size,
		// we use the processed versions size as the read bytes.
		return max(scanDetail.GetTotalVersionsSize(), scanDetail.GetProcessedVersionsSize())
	}
	// NOTE: The original design intended to account for all MVCC read
	// overhead, but TotalVersionsSize did not exist at the time, so
	// ProcessedVersionsSize was used instead, which only counts the
	// versions that are actually processed and excludes skipped MVCC
	// versions. Since this behavior has already been released, switching
	// to TotalVersionsSize would change the RU calculation. To avoid
	// unexpected impact on existing users, we only fix this in NextGen
	// and keep the legacy behavior here for now.
	return scanDetail.GetProcessedVersionsSize()
}

// TODO: find out a more accurate way to get the actual KV CPU time.
func getKVCPU(detailsV2 *kvrpcpb.ExecDetailsV2, details *kvrpcpb.ExecDetails) time.Duration {
	if timeDetail := detailsV2.GetTimeDetailV2(); timeDetail != nil {
		return time.Duration(timeDetail.GetProcessWallTimeNs())
	}
	if timeDetail := detailsV2.GetTimeDetail(); timeDetail != nil {
		return time.Duration(timeDetail.GetProcessWallTimeMs()) * time.Millisecond
	}
	if timeDetail := details.GetTimeDetail(); timeDetail != nil {
		return time.Duration(timeDetail.GetProcessWallTimeMs()) * time.Millisecond
	}
	return time.Duration(0)
}

// ReadBytes returns the read bytes of the response.
func (res *ResponseInfo) ReadBytes() uint64 {
	return res.readBytes
}

// KVCPU returns the KV CPU time of the response.
func (res *ResponseInfo) KVCPU() time.Duration {
	return res.kvCPU
}

// Succeed returns whether the KV request is successful.
// Todo: to fit https://github.com/tikv/pd/pull/5941
func (res *ResponseInfo) Succeed() bool {
	return true
}

func (res *ResponseInfo) ResponseSize() uint64 {
	return res.respSize
}
