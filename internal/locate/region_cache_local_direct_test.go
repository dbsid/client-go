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

package locate

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikvrpc"
)

func TestLocalLeaderDirectCacheGuards(t *testing.T) {
	rc := &RegionCache{
		clusterID: 777,
		mu: regionIndexMu{
			regions:        make(map[RegionVerID]*Region),
			latestVersions: make(map[uint64]RegionVerID),
			sorted:         NewSortedRegions(2),
		},
	}
	require.Equal(t, uint64(777), rc.ClusterID())

	// 1. Region with zero TiKV peers (e.g., only TiFlash peer) must NOT panic in
	//    maybeRebuildLocalSnap or lookupCachedLocalLeaderRegion.
	tiflashStore := &Store{
		storeID:   99,
		addr:      "127.0.0.1:3930",
		state:     uint64(resolved),
		storeType: tikvrpc.TiFlash,
	}
	tiflashRegion := &Region{
		meta: &metapb.Region{
			Id:          10,
			StartKey:    []byte("a"),
			EndKey:      []byte("b"),
			RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 1},
			Peers:       []*metapb.Peer{{Id: 101, StoreId: 99, Role: metapb.PeerRole_Learner}},
		},
		ttl: time.Now().Unix() + 60,
	}
	tiflashRS := &regionStore{
		stores:      []*Store{tiflashStore},
		storeEpochs: []uint32{0},
		workTiKVIdx: 0, // len(accessIndex[tiKVOnly]) == 0!
	}
	tiflashRS.accessIndex[tiFlashOnly] = []int{0}
	tiflashRegion.setStore(tiflashRS)

	// 2. Healthy local TiKV region.
	tikvStore := &Store{
		storeID:       1,
		addr:          "127.0.0.1:20160",
		state:         uint64(resolved),
		storeType:     tikvrpc.TiKV,
		livenessState: uint32(reachable),
		epoch:         5,
		labels:        []*metapb.StoreLabel{{Key: DCLabelKey, Value: "zone-a"}},
	}
	localRegion := &Region{
		meta: &metapb.Region{
			Id:          20,
			StartKey:    []byte("b"),
			EndKey:      []byte("c"),
			RegionEpoch: &metapb.RegionEpoch{ConfVer: 2, Version: 3},
			Peers:       []*metapb.Peer{{Id: 201, StoreId: 1, Role: metapb.PeerRole_Voter}},
		},
		ttl: time.Now().Unix() + 60,
	}
	localRS := &regionStore{
		stores:      []*Store{tikvStore},
		storeEpochs: []uint32{5},
		workTiKVIdx: 0,
	}
	localRS.accessIndex[tiKVOnly] = []int{0}
	localRegion.setStore(localRS)

	rc.mu.Lock()
	rc.mu.sorted.ReplaceOrInsert(tiflashRegion)
	rc.mu.sorted.ReplaceOrInsert(localRegion)
	rc.mu.regions[tiflashRegion.VerID()] = tiflashRegion
	rc.mu.regions[localRegion.VerID()] = localRegion
	rc.mu.version.Add(1)
	rc.mu.Unlock()

	isLocal := func(_ string, sid uint64) bool { return sid == 1 }

	// TiFlash-only region returns ok == false without panicking.
	_, _, _, _, _, _, _, ok := rc.TryGetCachedLocalLeader([]byte("a1"), isLocal)
	require.False(t, ok)

	// Local TiKV region succeeds and triggers maybeRebuildLocalSnap (which scans tiflashRegion safely!).
	oldCfg := config.GetGlobalConfig()
	t.Cleanup(func() { config.StoreGlobalConfig(oldCfg) })
	cfgNoZone := *oldCfg
	cfgNoZone.ZoneLabel = ""
	config.StoreGlobalConfig(&cfgNoZone)

	rid, confVer, ver, pid, sid, _, accessLoc, ok := rc.TryGetCachedLocalLeader([]byte("b1"), isLocal)
	require.True(t, ok)
	require.Equal(t, uint64(20), rid)
	require.Equal(t, uint64(2), confVer)
	require.Equal(t, uint64(3), ver)
	require.Equal(t, uint64(201), pid)
	require.Equal(t, uint64(1), sid)
	require.Equal(t, kv.AccessUnknown, accessLoc)

	// Matching ZoneLabel yields AccessLocalZone.
	cfgSameZone := *oldCfg
	cfgSameZone.ZoneLabel = "zone-a"
	config.StoreGlobalConfig(&cfgSameZone)
	_, _, _, _, _, _, accessLoc, ok = rc.TryGetCachedLocalLeader([]byte("b1"), isLocal)
	require.True(t, ok)
	require.Equal(t, kv.AccessLocalZone, accessLoc)

	// needDelayedReloadReady must reject cached direct lookup.
	localRegion.setSyncFlags(needDelayedReloadReady)
	_, _, _, _, _, _, _, ok = rc.TryGetCachedLocalLeader([]byte("b1"), isLocal)
	require.False(t, ok)
	localRegion.resetSyncFlags(needDelayedReloadReady)

	// Unreachable store liveness must reject cached direct lookup.
	atomic.StoreUint32(&tikvStore.livenessState, uint32(unreachable))
	_, _, _, _, _, _, _, ok = rc.TryGetCachedLocalLeader([]byte("b1"), isLocal)
	require.False(t, ok)
	atomic.StoreUint32(&tikvStore.livenessState, uint32(reachable))

	// Stale store epoch must reject cached direct lookup.
	atomic.StoreUint32(&tikvStore.epoch, 6)
	_, _, _, _, _, _, _, ok = rc.TryGetCachedLocalLeader([]byte("b1"), isLocal)
	require.False(t, ok)
	atomic.StoreUint32(&tikvStore.epoch, 5)

	// maybeRebuildLocalSnap must not renew TTL of cold regions.
	coldTTL := time.Now().Unix() + 5
	atomic.StoreInt64(&localRegion.ttl, coldTTL)
	rc.maybeRebuildLocalSnap(isLocal)
	require.Equal(t, coldTTL, atomic.LoadInt64(&localRegion.ttl))
}
