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

package txnsnapshot

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/internal/locate"
	"github.com/tikv/client-go/v2/internal/mockstore/mocktikv"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/oracle/oracles"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/txnlock"
	"github.com/tikv/client-go/v2/util"
	"github.com/tikv/client-go/v2/util/async"
)

type recordingTimeoutClient struct {
	calls    int
	timeouts []time.Duration
}

func (c *recordingTimeoutClient) Close() error                                { return nil }
func (c *recordingTimeoutClient) CloseAddr(string) error                      { return nil }
func (c *recordingTimeoutClient) SetEventListener(client.ClientEventListener) {}
func (c *recordingTimeoutClient) SendRequest(_ context.Context, _ string, _ *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	c.calls++
	c.timeouts = append(c.timeouts, timeout)
	return &tikvrpc.Response{Resp: &kvrpcpb.GetResponse{Value: []byte("ok")}}, nil
}
func (c *recordingTimeoutClient) SendRequestAsync(context.Context, string, *tikvrpc.Request, async.Callback[*tikvrpc.Response]) {
}

type expiredReadStubStore struct {
	rc  *locate.RegionCache
	cli client.Client
	orc oracle.Oracle
}

func (s *expiredReadStubStore) CheckVisibility(uint64) error           { return nil }
func (s *expiredReadStubStore) GetRegionCache() *locate.RegionCache    { return s.rc }
func (s *expiredReadStubStore) GetLockResolver() *txnlock.LockResolver { return nil }
func (s *expiredReadStubStore) GetTiKVClient() client.Client           { return s.cli }
func (s *expiredReadStubStore) GetOracle() oracle.Oracle               { return s.orc }
func (s *expiredReadStubStore) Go(fn func()) error                     { go fn(); return nil }
func (s *expiredReadStubStore) SendReq(*retry.Backoffer, *tikvrpc.Request, locate.RegionVerID, time.Duration) (*tikvrpc.Response, error) {
	return nil, nil
}

func TestTimeoutMillisCeilingRounding(t *testing.T) {
	require.Equal(t, uint64(0), timeoutMillis(0))
	require.Equal(t, uint64(0), timeoutMillis(-time.Millisecond))
	require.Equal(t, uint64(1), timeoutMillis(time.Nanosecond))
	require.Equal(t, uint64(1), timeoutMillis(500*time.Microsecond))
	require.Equal(t, uint64(1), timeoutMillis(time.Millisecond))
	require.Equal(t, uint64(2), timeoutMillis(1500*time.Microsecond))
	require.Equal(t, uint64(2), timeoutMillis(2*time.Millisecond))
}

func TestGetWithFirstReadDeadlineExpiredEnforcesRound1WithoutRPC(t *testing.T) {
	util.EnableFailpoints()
	mvccStore := mocktikv.MustNewMVCCStore()
	defer mvccStore.Close()
	cluster := mocktikv.NewCluster(mvccStore)
	mocktikv.BootstrapWithSingleStore(cluster)
	pdClient := mocktikv.NewPDClient(cluster)
	rc := locate.NewRegionCache(pdClient)
	defer rc.Close()

	// Even with a non-*RPCClient that does not consume WithOnceAttemptDeadline,
	// an expired firstReadDeadline must fail round 1 with DeadlineExceeded
	// without issuing a round-1 RPC, while round 2 recovers with ReadTimeoutShort.
	rec := &recordingTimeoutClient{}
	store := &expiredReadStubStore{rc: rc, cli: rec, orc: oracles.NewLocalOracle()}
	snap := NewTiKVSnapshot(store, math.MaxUint64, 0)
	snap.SetKVReadTimeout(50 * time.Millisecond)

	require.NoError(t, failpoint.Enable("tikvclient/noRetryOnRpcError", "return(true)"))
	bo1 := retry.NewBackofferWithVars(context.Background(), 5000, nil)
	_, err := snap.getWithFirstReadDeadline(context.Background(), bo1, []byte("k-expired"), kv.GetOptions{}, time.Now().Add(-time.Millisecond))
	require.NoError(t, failpoint.Disable("tikvclient/noRetryOnRpcError"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Zero(t, rec.calls, "expired firstReadDeadline must not send round-1 RPC")

	bo2 := retry.NewBackofferWithVars(context.Background(), 5000, nil)
	entry, err := snap.getWithFirstReadDeadline(context.Background(), bo2, []byte("k-recover"), kv.GetOptions{}, time.Now().Add(-time.Millisecond))
	require.NoError(t, err)
	require.Equal(t, []byte("ok"), entry.Value)
	require.Equal(t, 1, rec.calls)
	require.Equal(t, client.ReadTimeoutShort, rec.timeouts[0])
}
