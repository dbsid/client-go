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

package transaction

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/unionstore"
	tikv "github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/util"
)

func TestSetExpectedPrevCommitTSClonesKeyAndDisablesTxnFile(t *testing.T) {
	key := []byte("spec-key")
	txn := &KVTxn{
		startTS: 100,
		vars:    tikv.DefaultVars,
	}
	txn.SetExpectedPrevCommitTS(key, 50)
	key[0] = 'X'
	require.Equal(t, []byte("spec-key"), txn.expectedPrevCommitKey)
	require.Equal(t, uint64(50), txn.expectedPrevCommitTS)

	oldCfg := config.GetGlobalConfig()
	t.Cleanup(func() { config.StoreGlobalConfig(oldCfg) })
	cfg := *oldCfg
	cfg.TiKVClient.TxnChunkWriterAddr = "127.0.0.1:9999"
	config.StoreGlobalConfig(&cfg)

	memDB := unionstore.NewMemDB()
	require.NoError(t, memDB.Set([]byte("spec-key"), make([]byte, 4096)))
	txn.us = unionstore.NewUnionStore(memDB, nil)
	c := &twoPhaseCommitter{txn: txn}
	useFile, err := c.useTxnFile(context.Background())
	require.NoError(t, err)
	require.False(t, useFile)
}

func TestExpectedPrevCommitTSRejectsEmptyOrIneligibleMutations(t *testing.T) {
	// Empty mutation buffer with ExpectedPrevCommitTS must return ErrWriteConflict, never nil.
	txn := &KVTxn{
		store:         &stubKVStore{},
		startTS:       100,
		valid:         true,
		enable1PC:     true,
		vars:          tikv.DefaultVars,
		RequestSource: &util.RequestSource{},
		us:            unionstore.NewUnionStore(unionstore.NewMemDB(), nil),
	}
	txn.SetExpectedPrevCommitTS([]byte("k1"), 50)
	err := txn.Commit(context.Background())
	require.Error(t, err)
	_, isConflict := err.(*tikverr.ErrWriteConflict)
	require.True(t, isConflict, "expected ErrWriteConflict, got %v", err)

	// Single mutation with 1PC disabled must fail fast with ErrWriteConflict before TSO/cleanup.
	txn2 := &KVTxn{
		store:         &stubKVStore{},
		startTS:       100,
		valid:         true,
		enable1PC:     false,
		vars:          tikv.DefaultVars,
		RequestSource: &util.RequestSource{},
		us:            unionstore.NewUnionStore(unionstore.NewMemDB(), nil),
	}
	require.NoError(t, txn2.Set([]byte("k1"), []byte("v1")))
	txn2.SetExpectedPrevCommitTS([]byte("k1"), 50)
	err = txn2.Commit(context.Background())
	require.Error(t, err)
	_, isConflict = err.(*tikverr.ErrWriteConflict)
	require.True(t, isConflict, "expected ErrWriteConflict, got %v", err)

	// Key mismatch must fail fast with ErrWriteConflict.
	txn3 := &KVTxn{
		store:         &stubKVStore{},
		startTS:       100,
		valid:         true,
		enable1PC:     true,
		vars:          tikv.DefaultVars,
		RequestSource: &util.RequestSource{},
		us:            unionstore.NewUnionStore(unionstore.NewMemDB(), nil),
	}
	require.NoError(t, txn3.Set([]byte("k2"), []byte("v2")))
	txn3.SetExpectedPrevCommitTS([]byte("k1"), 50)
	err = txn3.Commit(context.Background())
	require.Error(t, err)
	_, isConflict = err.(*tikverr.ErrWriteConflict)
	require.True(t, isConflict, "expected ErrWriteConflict, got %v", err)
}
