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

// NOTE: The code in this file is based on code from the
// TiDB project, licensed under the Apache License v 2.0
//
// https://github.com/pingcap/tidb/tree/cc5e161ac06827589c4966674597c137cc9e809c/store/tikv/client.go
//

// Copyright 2021 PingCAP, Inc.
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
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/internal/apicodec"
	"github.com/tikv/client-go/v2/internal/client"
)

// Client is a client that sends RPC.
// It should not be used after calling Close().
type Client = client.Client

// ClientEventListener is a listener to handle events produced by `Client`.
type ClientEventListener = client.ClientEventListener

// ClientOpt defines the option to create RPC client.
type ClientOpt = client.Opt

// WithSecurity is used to set security config.
func WithSecurity(security config.Security) ClientOpt {
	return client.WithSecurity(security)
}

// WithCodec is used to set client codec.
func WithCodec(codec apicodec.Codec) ClientOpt {
	return client.WithCodec(codec)
}

// LocalStore is a TiKV store running in the same process as the client.
// Requests to it bypass gRPC. See client.LocalStore.
type LocalStore = client.LocalStore

// LocalHealthReporter is optionally implemented by a LocalStore to deliver the
// store's health feedback. See client.LocalHealthReporter.
type LocalHealthReporter = client.LocalHealthReporter

// LocalCmdCaller is optionally implemented by a LocalStore to dispatch fast
// commands synchronously. See client.LocalCmdCaller.
type LocalCmdCaller = client.LocalCmdCaller

// LocalFastSyncStore is optionally implemented by a LocalStore to execute point
// Get/BatchGet/PessimisticLock calls without protobuf marshaling.
type LocalFastSyncStore = client.LocalFastSyncStore

// LocalFastCopSyncStore is optionally implemented by a LocalStore to execute
// unary DAG Coprocessor calls without outer protobuf marshaling.
type LocalFastCopSyncStore = client.LocalFastCopSyncStore

// LocalDirectGetReq, LocalDirectGetResp, and LocalDirectGetStore allow
// KVSnapshot.Get to call an embedded local store without protobuf wrappers.
type LocalDirectGetReq = client.LocalDirectGetReq
type LocalDirectGetResp = client.LocalDirectGetResp
type LocalDirectGetStore = client.LocalDirectGetStore

// LocalDirectPrewriteMutation, LocalDirectPrewriteReq, LocalDirectPrewriteResp,
// and LocalDirectPrewriteStore allow twoPhaseCommitter to execute optimistic
// 1PC Prewrite directly without protobuf wrappers.
type LocalDirectPrewriteMutation = client.LocalDirectPrewriteMutation
type LocalDirectPrewriteReq = client.LocalDirectPrewriteReq
type LocalDirectPrewriteResp = client.LocalDirectPrewriteResp
type LocalDirectPrewriteStore = client.LocalDirectPrewriteStore

// ErrLocalStoreUnavailable tells the client to fall back to gRPC.
var ErrLocalStoreUnavailable = client.ErrLocalStoreUnavailable

// WrapLocalPreSubmitError marks an error returned by LocalDirectPrewriteStore
// as having occurred strictly before submitting to local Raft.
func WrapLocalPreSubmitError(err error) error {
	return client.WrapLocalPreSubmitError(err)
}

// UnwrapLocalPreSubmitError unwraps an error wrapped by WrapLocalPreSubmitError.
func UnwrapLocalPreSubmitError(err error) (error, bool) {
	return client.UnwrapLocalPreSubmitError(err)
}

// WithLocalStore sets the in-process store used by the RPC client.
func WithLocalStore(store LocalStore) ClientOpt {
	return client.WithLocalStore(store)
}

// SetDefaultLocalStore installs the process-wide in-process store used by RPC
// clients created without WithLocalStore. Embedded deployments call it once
// before creating the KV store.
func SetDefaultLocalStore(store LocalStore) {
	client.SetDefaultLocalStore(store)
}

// HasDefaultLocalStore reports whether a process-wide embedded local store is
// registered.
func HasDefaultLocalStore() bool {
	return client.HasDefaultLocalStore()
}

// ResolveDirectLocalStore returns the effective in-process LocalStore for c,
// honoring WithLocalStore overrides and RPCClient.Close().
func ResolveDirectLocalStore(c Client) LocalStore {
	return client.ResolveDirectLocalStore(c)
}

// Timeout durations.
const (
	ReadTimeoutMedium     = client.ReadTimeoutMedium
	ReadTimeoutShort      = client.ReadTimeoutShort
	MaxWriteExecutionTime = client.MaxWriteExecutionTime
)

// NewRPCClient creates a client that manages connections and rpc calls with tikv-servers.
func NewRPCClient(opts ...ClientOpt) *client.RPCClient {
	return client.NewRPCClient(opts...)
}
