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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikvrpc"
)

type shortFeedbackStore struct{ fakeLocalStore }

func (s *shortFeedbackStore) HealthFeedback() (*kvrpcpb.HealthFeedback, time.Duration, error) {
	return &kvrpcpb.HealthFeedback{StoreId: s.storeID, FeedbackSeqNo: 1, SlowScore: 7}, time.Second, nil
}

func TestReviewSuccessFeedback(t *testing.T) {
	s := &shortFeedbackStore{fakeLocalStore{addr: "127.0.0.1:1", storeID: 7}}
	cli := NewRPCClient(WithLocalStore(s))
	defer cli.Close()
	cli.SetEventListener(&feedbackRecorder{})
	_, err := cli.SendRequest(context.Background(), s.addr, newLocalGetRequest(7), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	d := time.Until(time.Unix(0, cli.option.localFeedbackAt.Load()))
	if d > time.Second {
		t.Errorf("1s successful fetch interval, next due in %s", d)
	}
}

type controlledFeedbackStore struct {
	fakeLocalStore
	calls       atomic.Int32
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	failFetch   atomic.Bool
	nilFeedback atomic.Bool
	intervalNs  atomic.Int64
	enteredCh   chan struct{}
	releaseCh   chan struct{}
	blockFetch  atomic.Bool
}

func (s *controlledFeedbackStore) HealthFeedback() (*kvrpcpb.HealthFeedback, time.Duration, error) {
	cur := s.inFlight.Add(1)
	for {
		prev := s.maxInFlight.Load()
		if cur <= prev || s.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer s.inFlight.Add(-1)

	seq := s.calls.Add(1)
	if s.blockFetch.Load() {
		select {
		case s.enteredCh <- struct{}{}:
		default:
		}
		<-s.releaseCh
	}
	if s.failFetch.Load() {
		return nil, 0, errors.New("feedback unavailable")
	}
	if s.nilFeedback.Load() {
		return nil, time.Second, nil
	}
	return &kvrpcpb.HealthFeedback{
		StoreId:       s.storeID,
		FeedbackSeqNo: uint64(seq),
		SlowScore:     25,
	}, time.Duration(s.intervalNs.Load()), nil
}

func TestReviewHealthFeedbackConcurrentSingleFlightAndBackoffRecovery(t *testing.T) {
	s := &controlledFeedbackStore{
		fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 7},
		enteredCh:      make(chan struct{}, 1),
		releaseCh:      make(chan struct{}),
	}
	s.intervalNs.Store(int64(time.Second))
	s.blockFetch.Store(true)

	cli := NewRPCClient(WithLocalStore(s))
	defer cli.Close()
	rec := &feedbackRecorder{}
	cli.SetEventListener(rec)

	// 1. Concurrent callers while HealthFeedback() is in flight must not duplicate fetches.
	const callers = 16
	errs := make([]error, callers)
	var wg sync.WaitGroup
	wg.Add(callers)
	go func() {
		<-s.enteredCh
		// Give all sibling callers time to hit maybeLocalHealthFeedback concurrently.
		time.Sleep(10 * time.Millisecond)
		close(s.releaseCh)
	}()
	for i := range callers {
		go func(i int) {
			defer wg.Done()
			_, errs[i] = cli.SendRequest(context.Background(), s.addr, newLocalGetRequest(7), time.Second)
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		require.NoError(t, err, "caller %d", i)
	}
	require.Equal(t, int32(1), s.maxInFlight.Load(), "concurrent fetches must be single-flight")
	require.Equal(t, int32(1), s.calls.Load(), "HealthFeedback must be invoked once per interval")
	d := time.Until(time.Unix(0, cli.option.localFeedbackAt.Load()))
	require.LessOrEqual(t, d, time.Second)
	require.Greater(t, d, time.Duration(0))

	// 2. Failure backs off by localFeedbackRetry (10s), then recovers to 1s on next success.
	s.blockFetch.Store(false)
	s.failFetch.Store(true)
	cli.option.localFeedbackAt.Store(0)
	_, err := cli.SendRequest(context.Background(), s.addr, newLocalGetRequest(7), time.Second)
	require.NoError(t, err)
	require.Equal(t, int32(2), s.calls.Load())
	backoffRem := time.Until(time.Unix(0, cli.option.localFeedbackAt.Load()))
	require.Greater(t, backoffRem, 5*time.Second, "failed fetch must back off by 10s")

	// Nil feedback also backs off by 10s.
	s.failFetch.Store(false)
	s.nilFeedback.Store(true)
	cli.option.localFeedbackAt.Store(0)
	_, err = cli.SendRequest(context.Background(), s.addr, newLocalGetRequest(7), time.Second)
	require.NoError(t, err)
	require.Equal(t, int32(3), s.calls.Load())
	require.Greater(t, time.Until(time.Unix(0, cli.option.localFeedbackAt.Load())), 5*time.Second)

	// Recovery after backoff expires returns to the configured 1s interval.
	s.nilFeedback.Store(false)
	cli.option.localFeedbackAt.Store(0)
	_, err = cli.SendRequest(context.Background(), s.addr, newLocalGetRequest(7), time.Second)
	require.NoError(t, err)
	require.Equal(t, int32(4), s.calls.Load())
	recoveryRem := time.Until(time.Unix(0, cli.option.localFeedbackAt.Load()))
	require.LessOrEqual(t, recoveryRem, time.Second)
	require.Greater(t, recoveryRem, time.Duration(0))
}

func TestReviewHealthFeedbackNonPositiveIntervalThrottled(t *testing.T) {
	for _, interval := range []time.Duration{0, -time.Second} {
		s := &controlledFeedbackStore{
			fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 7},
			enteredCh:      make(chan struct{}, 1),
			releaseCh:      make(chan struct{}),
		}
		s.intervalNs.Store(int64(interval))

		cli := NewRPCClient(WithLocalStore(s))
		rec := &feedbackRecorder{}
		cli.SetEventListener(rec)

		for range 8 {
			_, err := cli.SendRequest(context.Background(), s.addr, newLocalGetRequest(7), time.Second)
			require.NoError(t, err)
		}
		require.Equal(t, int32(1), s.calls.Load(), "non-positive interval (%v) must still throttle subsequent local calls", interval)
		rec.mu.Lock()
		delivered := len(rec.got)
		var slowScore int32
		if delivered > 0 {
			slowScore = rec.got[0].GetSlowScore()
		}
		rec.mu.Unlock()
		require.Equal(t, 1, delivered, "feedback must still be delivered when interval <= 0")
		require.Equal(t, int32(25), slowScore)
		require.Greater(t, time.Until(time.Unix(0, cli.option.localFeedbackAt.Load())), 5*time.Second,
			"non-positive interval must fall back to localFeedbackRetry throttling")
		require.NoError(t, cli.Close())
	}
}

func TestDirectLocalStoreCloseDoesNotLeakSampler(t *testing.T) {
	for range 200 {
		s := &controlledFeedbackStore{
			fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 7},
			enteredCh:      make(chan struct{}, 1),
			releaseCh:      make(chan struct{}),
		}
		s.intervalNs.Store(int64(time.Millisecond))
		cli := NewRPCClient(WithLocalStore(s))

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(3)
		for range 2 {
			go func() {
				defer wg.Done()
				<-start
				for range 20 {
					_ = cli.DirectLocalStore()
				}
			}()
		}
		go func() {
			defer wg.Done()
			<-start
			_ = cli.Close()
		}()
		close(start)
		wg.Wait()

		_, leaked := localSamplers.Load(s)
		require.False(t, leaked, "closed RPCClient must never remain registered in localSamplers")
		require.Nil(t, cli.DirectLocalStore())
	}
}

func TestTwoClientsSharingLocalStoreCloseDoesNotStarvePeer(t *testing.T) {
	s := &controlledFeedbackStore{
		fakeLocalStore: fakeLocalStore{addr: "127.0.0.1:1", storeID: 7},
		enteredCh:      make(chan struct{}, 1),
		releaseCh:      make(chan struct{}),
	}
	s.intervalNs.Store(int64(time.Millisecond))

	c1 := NewRPCClient(WithLocalStore(s))
	defer c1.Close()
	rec1 := &feedbackRecorder{}
	c1.SetEventListener(rec1)
	wrapped1 := NewReqCollapse(NewInterceptedClient(c1))

	c2 := NewRPCClient(WithLocalStore(s))
	rec2 := &feedbackRecorder{}
	c2.SetEventListener(rec2)
	wrapped2 := NewReqCollapse(NewInterceptedClient(c2))

	// Both clients resolve the shared LocalStore; c2 overwrites localSamplers, then closes.
	require.Same(t, s, ResolveDirectLocalStore(wrapped1))
	require.Same(t, s, ResolveDirectLocalStore(wrapped2))
	require.NoError(t, c2.Close())

	// c2.Close() cleared localSamplers for s, yet wrapped1 must dispatch directly
	// to c1 and deliver health feedback to rec1 without starvation.
	MaybeSampleLocalHealthFeedback(wrapped1, s, tikvrpc.CmdGet)
	require.Equal(t, int32(1), s.calls.Load())
	rec1.mu.Lock()
	got1 := len(rec1.got)
	rec1.mu.Unlock()
	require.Equal(t, 1, got1, "c1 must still receive health feedback after c2.Close()")
	rec2.mu.Lock()
	got2 := len(rec2.got)
	rec2.mu.Unlock()
	require.Zero(t, got2, "closed c2 must not receive health feedback")

	// Even with concurrent sampling and c2 reuse/close, c1 keeps receiving feedback.
	time.Sleep(5 * time.Millisecond)
	MaybeSampleLocalHealthFeedback(wrapped1, s, tikvrpc.CmdPrewrite)
	require.Equal(t, int32(2), s.calls.Load())
	rec1.mu.Lock()
	got1 = len(rec1.got)
	rec1.mu.Unlock()
	require.Equal(t, 2, got1)
}
