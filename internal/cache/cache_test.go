// Copyright 2023-2026 The Oxia Authors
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

package cache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/oxia-db/oxia-client-go/internal/common/failpoint"
)

var (
	errKeyNotFound         = errors.New("key not found")
	errUnexpectedVersionId = errors.New("unexpected version id")
)

// Serves the records from memory. The gets and the puts fail with getErr and
// putErr, if set.
type recordsClient struct {
	sync.Mutex
	records map[string][]byte
	gets    atomic.Int64
	// Runs once, in the next Get, after it read the record
	afterNextRead func()
	getErr        error
	putErr        error
	// The expected versions of the puts
	expected []*int64
}

type (
	testAPI   = API[string, int64, *int64, struct{}, *Optional[string]]
	testCache = Cache[string, int64, *int64, struct{}, *Optional[string], func(*Optional[string]) (string, error)]
)

func newTestCache(client *recordsClient, serialize func(any) ([]byte, error)) (*testCache, error) {
	return newCache[string, int64, *int64, struct{}, *Optional[string], func(*Optional[string]) (string, error)](
		client.api(), nil, serialize, json.Unmarshal)
}

func (r *recordsClient) api() testAPI {
	return testAPI{
		Put:                    r.put,
		Delete:                 r.del,
		Get:                    r.get,
		ExpectedVersion:        func(existing *int64) *int64 { return existing },
		ToOptional:             func(v *Optional[string]) *Optional[string] { return v },
		ErrKeyNotFound:         errKeyNotFound,
		ErrUnexpectedVersionId: errUnexpectedVersionId,
	}
}

func (r *recordsClient) put(_ context.Context, key string, data []byte, expected ...*int64) (string, int64, error) {
	r.Lock()
	defer r.Unlock()

	r.expected = append(r.expected, expected...)
	if r.putErr != nil {
		return "", 0, r.putErr
	}
	r.records[key] = data
	return key, 7, nil
}

func (r *recordsClient) del(_ context.Context, key string, _ ...struct{}) error {
	r.write(key, nil)
	return nil
}

func (r *recordsClient) get(_ context.Context, key string) ([]byte, int64, error) {
	r.gets.Add(1)

	r.Lock()
	value, found := r.records[key]
	afterRead := r.afterNextRead
	r.afterNextRead = nil
	getErr := r.getErr
	r.Unlock()

	if getErr != nil {
		return nil, 0, getErr
	}
	if afterRead != nil {
		afterRead()
	}
	if !found {
		return nil, 0, errKeyNotFound
	}
	return value, 7, nil
}

func (r *recordsClient) write(key string, value *string) {
	r.Lock()
	defer r.Unlock()

	if value == nil {
		delete(r.records, key)
		return
	}
	r.records[key], _ = json.Marshal(*value)
}

// Runs change while a Get of the cache is loading "/key", after the server read
// the record, and returns once the load is done.
func loadRacing(t *testing.T, client *recordsClient, change func(c *testCache)) *testCache {
	t.Helper()

	c, err := newTestCache(client, json.Marshal)
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, c.Close())
	})

	read := make(chan struct{})
	release := make(chan struct{})
	client.afterNextRead = func() {
		close(read)
		<-release
	}

	loaded := make(chan struct{})
	go func() {
		defer close(loaded)
		_, _, _ = c.Get(context.Background(), "/key")
	}()

	<-read
	change(c)
	close(release)
	<-loaded
	return c
}

func assertRecord(t *testing.T, c *testCache, expected *string) {
	t.Helper()

	value, _, err := c.Get(context.Background(), "/key")
	if expected == nil {
		assert.ErrorIs(t, err, errKeyNotFound, "value: %q", value)
	} else {
		assert.NoError(t, err)
		assert.Equal(t, *expected, value)
	}

	c.loadsMutex.Lock()
	defer c.loadsMutex.Unlock()
	assert.Empty(t, c.loads)
}

// A notification that evicts a key while a Get is loading it from the server
// must not let the load cache the record as it was before the change.
func TestCache_LoadRacingNotification(t *testing.T) {
	v1, v2 := "v1", "v2"
	for _, test := range []struct {
		name   string
		before *string
		after  *string
		event  Event
	}{
		{"created", nil, &v1, Event{Key: "/key"}},
		{"modified", &v1, &v2, Event{Key: "/key"}},
		{"deleted", &v1, nil, Event{Key: "/key"}},
		{"range-deleted", &v1, nil, Event{Key: "/a", All: true}},
		{"missed", &v1, &v2, Event{VersionId: -1, All: true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := &recordsClient{records: map[string][]byte{}}
			client.write("/key", test.before)

			c := loadRacing(t, client, func(c *testCache) {
				client.write("/key", test.after)
				c.handleEvent(test.event)
			})
			assertRecord(t, c, test.after)
		})
	}
}

// Nor must a Put or a Delete through the cache.
func TestCache_LoadRacingWrite(t *testing.T) {
	v1, v2 := "v1", "v2"

	t.Run("put", func(t *testing.T) {
		client := &recordsClient{records: map[string][]byte{}}
		client.write("/key", &v1)

		c := loadRacing(t, client, func(c *testCache) {
			_, _, err := c.Put(context.Background(), "/key", v2)
			assert.NoError(t, err)
		})
		assertRecord(t, c, &v2)
	})

	t.Run("delete", func(t *testing.T) {
		client := &recordsClient{records: map[string][]byte{}}
		client.write("/key", &v1)

		c := loadRacing(t, client, func(c *testCache) {
			assert.NoError(t, c.Delete(context.Background(), "/key"))
		})
		assertRecord(t, c, nil)
	})
}

// A Get after a Put or a Delete through the cache returns the written record,
// also when a Get loaded the key just before: ristretto buffers the Set of the
// load, which must not be applied after the eviction of the write.
func TestCacheGetAfterWrite(t *testing.T) {
	const keys = 2_000
	v1, v2 := "v1", "v2"

	t.Run("put", func(t *testing.T) {
		client := &recordsClient{records: map[string][]byte{}}
		c, err := newTestCache(client, json.Marshal)
		require.NoError(t, err)
		defer c.Close()

		for i := range keys {
			key := fmt.Sprintf("/key-%d", i)
			if i%2 == 0 {
				client.write(key, &v1)
			}
			_, _, _ = c.Get(context.Background(), key)
			_, _, err := c.Put(context.Background(), key, v2)
			require.NoError(t, err)

			value, _, err := c.Get(context.Background(), key)
			require.NoError(t, err, key)
			require.Equal(t, v2, value, key)
		}
	})

	t.Run("delete", func(t *testing.T) {
		client := &recordsClient{records: map[string][]byte{}}
		c, err := newTestCache(client, json.Marshal)
		require.NoError(t, err)
		defer c.Close()

		for i := range keys {
			key := fmt.Sprintf("/key-%d", i)
			client.write(key, &v1)
			_, _, err := c.Get(context.Background(), key)
			require.NoError(t, err)
			require.NoError(t, c.Delete(context.Background(), key))

			_, _, err = c.Get(context.Background(), key)
			require.ErrorIs(t, err, errKeyNotFound, key)
		}
	})
}

// A Get that loads a key while the cache closes returns.
func TestCacheGetLoadingWhileClosing(t *testing.T) {
	v1 := "v1"
	client := &recordsClient{records: map[string][]byte{}}
	client.write("/key", &v1)
	c, err := newTestCache(client, json.Marshal)
	require.NoError(t, err)

	read := make(chan struct{})
	release := make(chan struct{})
	client.afterNextRead = func() {
		close(read)
		<-release
	}
	loaded := make(chan error, 1)
	go func() {
		_, _, err := c.Get(context.Background(), "/key")
		loaded <- err
	}()

	<-read
	require.NoError(t, c.Close())
	close(release)
	select {
	case err := <-loaded:
		assert.NoError(t, err)
	case <-time.After(10 * time.Second):
		assert.Fail(t, "the Get did not return")
	}
}

// The notification of another key must not keep a load from caching the record.
func TestCache_LoadRacingOtherKeyNotification(t *testing.T) {
	v1 := "v1"
	client := &recordsClient{records: map[string][]byte{}}
	client.write("/key", &v1)

	c := loadRacing(t, client, func(c *testCache) {
		client.write("/other", &v1)
		c.handleEvent(Event{Key: "/other"})
	})
	assertRecord(t, c, &v1)
	assert.EqualValues(t, 1, client.gets.Load(), "the second Get read the server")
}

func TestNewCacheFailsWhenTheValueCacheFails(t *testing.T) {
	if !failpoint.Enabled {
		t.Skip("needs failpoints: disabled by the disable_trap tag")
	}
	injected := errors.New("injected")
	notifications := &testNotifications{ch: make(chan Event)}
	cm := NewManager(notifications, func(e Event) Event { return e }, failpoint.New(map[string]func() error{
		"newCache.valueCache": func() error { return injected },
	}))

	client := &recordsClient{}
	_, err := New(cm, client.api(), json.Marshal, json.Unmarshal,
		func(c *testCache) *testCache { return c })

	assert.ErrorIs(t, err, injected)
	assert.Empty(t, cm.caches)
	assert.NoError(t, cm.Close())
}

// The cache manager stops once the notifications end.
func TestCacheManagerStopsWhenNotificationsEnd(t *testing.T) {
	notifications := &testNotifications{ch: make(chan Event)}
	cm := NewManager(notifications, func(e Event) Event { return e }, nil)

	close(notifications.ch)
	assertManagerEnds(t)
	assert.NoError(t, cm.Close())
}

func TestCacheManagerHandleNotificationLogsAtDebugLevel(t *testing.T) {
	logs := captureDebugLogs(t)
	client := &recordsClient{records: map[string][]byte{}}
	c, err := newTestCache(client, json.Marshal)
	require.NoError(t, err)
	defer func() { assert.NoError(t, c.Close()) }()
	value := "v1"
	client.write("/key", &value)
	_, _, err = c.Get(context.Background(), "/key")
	require.NoError(t, err)
	cm := &Manager{ctx: context.Background(), caches: []evictor{c}}

	value = "v2"
	client.write("/key", &value)
	cm.handleEvent(Event{Type: "modified", Key: "/key", VersionId: 1})

	assert.Contains(t, logs.messages(), "Received notification")
	cached, _, err := c.Get(context.Background(), "/key")
	require.NoError(t, err)
	assert.Equal(t, "v2", cached)
}

func TestCachePutFailsOnSerializationError(t *testing.T) {
	errSerialize := errors.New("unsupported value")
	client := &recordsClient{records: map[string][]byte{}}
	c, err := newTestCache(client, func(any) ([]byte, error) { return nil, errSerialize })
	require.NoError(t, err)
	defer func() { assert.NoError(t, c.Close()) }()

	_, _, err = c.Put(context.Background(), "/key", "v1")
	assert.ErrorIs(t, err, errSerialize)
	assert.Empty(t, client.records)
}

// A key that does not exist is cached as such.
func TestCacheGetCachesKeyNotFound(t *testing.T) {
	client := &recordsClient{records: map[string][]byte{}}
	c, err := newTestCache(client, json.Marshal)
	require.NoError(t, err)
	defer func() { assert.NoError(t, c.Close()) }()

	_, _, err = c.Get(context.Background(), "/key")
	assert.ErrorIs(t, err, errKeyNotFound)
	c.valueCache.Wait()

	_, _, err = c.Get(context.Background(), "/key")
	assert.ErrorIs(t, err, errKeyNotFound)
	assert.EqualValues(t, 1, client.gets.Load(), "the second Get read the server")
}

// A failed read is not cached.
func TestCacheGetFailsOnReadError(t *testing.T) {
	errRead := errors.New("read failed")
	client := &recordsClient{records: map[string][]byte{}, getErr: errRead}
	c, err := newTestCache(client, json.Marshal)
	require.NoError(t, err)
	defer func() { assert.NoError(t, c.Close()) }()

	_, _, err = c.Get(context.Background(), "/key")
	assert.ErrorIs(t, err, errRead)
	c.valueCache.Wait()

	_, _, err = c.Get(context.Background(), "/key")
	assert.ErrorIs(t, err, errRead)
	assert.EqualValues(t, 2, client.gets.Load())
}

func TestCacheReadModifyUpdateCreatesMissingRecord(t *testing.T) {
	client := &recordsClient{records: map[string][]byte{}}
	c, err := newTestCache(client, json.Marshal)
	require.NoError(t, err)
	defer func() { assert.NoError(t, c.Close()) }()

	err = c.ReadModifyUpdate(context.Background(), "/key", func(v *Optional[string]) (string, error) {
		assert.True(t, v.Empty())
		return "v1", nil
	})
	require.NoError(t, err)

	client.Lock()
	defer client.Unlock()
	assert.JSONEq(t, `"v1"`, string(client.records["/key"]))
}

func TestCacheReadModifyUpdateFailsWithoutRetrying(t *testing.T) {
	errFailure := errors.New("failure")
	for _, test := range []struct {
		name   string
		getErr error
		putErr error
		modify func(*Optional[string]) (string, error)
	}{
		{"read-error", errFailure, nil, func(*Optional[string]) (string, error) { return "v1", nil }},
		{"modify-error", nil, nil, func(*Optional[string]) (string, error) { return "", errFailure }},
		{"write-error", nil, errFailure, func(*Optional[string]) (string, error) { return "v1", nil }},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := &recordsClient{records: map[string][]byte{}, getErr: test.getErr, putErr: test.putErr}
			c, err := newTestCache(client, json.Marshal)
			require.NoError(t, err)
			defer func() { assert.NoError(t, c.Close()) }()

			attempts := 0
			err = c.ReadModifyUpdate(context.Background(), "/key", func(v *Optional[string]) (string, error) {
				attempts++
				return test.modify(v)
			})
			assert.ErrorIs(t, err, errFailure)
			assert.LessOrEqual(t, attempts, 1)
			assert.EqualValues(t, 1, client.gets.Load())
		})
	}
}

// testNotifications delivers the notifications that the test sends on ch.
type testNotifications struct {
	ch     chan Event
	closed atomic.Bool
}

func (n *testNotifications) Ch() <-chan Event { return n.ch }

func (n *testNotifications) Close() error {
	n.closed.Store(true)
	return nil
}

// debugLogs records the messages of all the log records, at every level.
type debugLogs struct {
	sync.Mutex
	logged []string
}

func (*debugLogs) Enabled(context.Context, slog.Level) bool { return true }

func (l *debugLogs) Handle(_ context.Context, record slog.Record) error {
	l.Lock()
	defer l.Unlock()
	l.logged = append(l.logged, record.Message)
	return nil
}

func (l *debugLogs) WithAttrs([]slog.Attr) slog.Handler { return l }

func (l *debugLogs) WithGroup(string) slog.Handler { return l }

func (l *debugLogs) messages() []string {
	l.Lock()
	defer l.Unlock()
	return append([]string(nil), l.logged...)
}

// captureDebugLogs makes the default logger record its messages, until the test ends.
func captureDebugLogs(t *testing.T) *debugLogs {
	t.Helper()
	logs := &debugLogs{}
	previous := slog.Default()
	slog.SetDefault(slog.New(logs))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return logs
}

// assertManagerEnds asserts that the goroutines of the managers end.
func assertManagerEnds(t *testing.T) {
	t.Helper()

	assert.Eventually(t, func() bool {
		var stacks strings.Builder
		_ = pprof.Lookup("goroutine").WriteTo(&stacks, 2)
		return !strings.Contains(stacks.String(), "created by github.com/oxia-db/oxia-client-go/internal/cache.NewManager")
	}, 10*time.Second, 10*time.Millisecond)
}

// The update is conditional on the version that was read, and retried on a conflict.
func TestCacheReadModifyUpdateRetriesOnConflict(t *testing.T) {
	v1 := "v1"
	client := &recordsClient{records: map[string][]byte{}, putErr: errUnexpectedVersionId}
	client.write("/key", &v1)
	c, err := newTestCache(client, json.Marshal)
	require.NoError(t, err)
	defer func() { assert.NoError(t, c.Close()) }()

	attempts := 0
	require.NoError(t, c.ReadModifyUpdate(t.Context(), "/key", func(v *Optional[string]) (string, error) {
		attempts++
		if attempts == 2 {
			client.putErr = nil
		}
		return v.MustGet() + "-modified", nil
	}))
	assert.Equal(t, []*int64{new(int64(7)), new(int64(7))}, client.expected)
	assert.JSONEq(t, `"v1-modified"`, string(client.records["/key"]))
}
