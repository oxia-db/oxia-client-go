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

package tests

import (
	"context"
	"runtime/pprof"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/oxia-db/oxia-client-go"
	"github.com/oxia-db/oxia-client-go/internal/model"
)

// syncWrites are the writes of the key "queued", with every write operation of
// the SyncClient.
var syncWrites = []struct {
	name  string
	write func(context.Context, oxia.SyncClient) error
}{
	{"put", func(ctx context.Context, client oxia.SyncClient) error {
		_, _, err := client.Put(ctx, "queued", []byte("value"))
		return err
	}},
	{"delete", func(ctx context.Context, client oxia.SyncClient) error {
		return client.Delete(ctx, "queued")
	}},
	{"delete-range", func(ctx context.Context, client oxia.SyncClient) error {
		return client.DeleteRange(ctx, "queued", "queued/")
	}},
}

// assertNotSentWrite writes the key "queued" with a context that ends before
// the write can be sent: it must fail with an error telling that it was not
// sent.
func assertNotSentWrite(t *testing.T, write func(context.Context, oxia.SyncClient) error, client oxia.SyncClient) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	err := write(ctx, client)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.True(t, model.IsNotSent(err), "the error must tell that the write was not sent: %v", err)
}

// With a single write in flight per shard, the writes queued behind one that
// the leader does not answer, e.g. because it was deposed, can wait longer than
// the context of their caller. Once the SyncClient reported the failure, the
// write must never be sent: the application can issue it again.
func TestSyncClient_QueuedWriteIsNotSentAfterItsContextEnds(t *testing.T) {
	for _, tt := range syncWrites {
		t.Run(tt.name, func(t *testing.T) {
			leader := startLeaderServer(t)
			leader.elect()
			client, err := oxia.NewSyncClient(leader.address)
			require.NoError(t, err)
			defer func() {
				assert.NoError(t, client.Close())
			}()

			stuck := make(chan error, 1)
			go func() {
				_, _, err := client.Put(context.Background(), "stuck", []byte("value"))
				stuck <- err
			}()
			assert.Equal(t, "stuck", leader.nextReceived(t))

			assertNotSentWrite(t, tt.write, client)

			close(leader.release)
			assert.NoError(t, <-stuck)

			// The next write is sent after the queued one would have been
			_, _, err = client.Put(context.Background(), "next", []byte("value"))
			assert.NoError(t, err)
			assert.Equal(t, "next", leader.nextReceived(t))
		})
	}
}

// While the shard has no leader, e.g. during an election, the client retries
// a write without sending it. The write must not be sent once the SyncClient
// reported the failure, although its request was already being retried.
func TestSyncClient_WriteIsNotSentAfterItsContextEndsWithoutLeader(t *testing.T) {
	for _, tt := range syncWrites {
		t.Run(tt.name, func(t *testing.T) {
			leader := startLeaderServer(t)
			client, err := oxia.NewSyncClient(leader.address)
			require.NoError(t, err)
			defer func() {
				assert.NoError(t, client.Close())
			}()

			assertNotSentWrite(t, tt.write, client)

			leader.elect()

			// The next write is sent after the queued one would have been
			_, _, err = client.Put(context.Background(), "next", []byte("value"))
			assert.NoError(t, err)
			assert.Equal(t, "next", leader.nextReceived(t))
		})
	}
}

// The SyncClient fails a list with the error of the first shard that fails,
// e.g. when no server supports an option of the request. The lists of the
// other shards end with it, although the context of the caller is not done.
func TestSyncClientListFailsWithTheFirstShardError(t *testing.T) {
	failure := status.Error(codes.InvalidArgument, "shard unavailable")
	for _, test := range []struct {
		name string
		keys map[int64][]string
		errs map[int64]error
	}{
		{"every-shard-fails", nil, map[int64]error{0: failure, 1: failure, 2: failure, 3: failure}},
		{"one-shard-fails", map[int64][]string{1: {"a", "b"}, 2: {"c", "d"}, 3: {"e", "f"}},
			map[int64]error{0: failure}},
	} {
		t.Run(test.name, func(t *testing.T) {
			leader := startLeaderServer(t)
			leader.shards, leader.keys, leader.errs = 4, test.keys, test.errs
			leader.elect()
			client, err := oxia.NewSyncClient(leader.address)
			require.NoError(t, err)
			defer func() { assert.NoError(t, client.Close()) }()

			keys, err := client.List(context.Background(), "a", "z") //nolint:staticcheck
			assert.ErrorContains(t, err, "shard unavailable")
			assert.Nil(t, keys)
			assertGoroutinesEnd(t, "/internal/client.List[...]")
		})
	}
}

func TestSyncClientListFailsOnceItsContextIsDone(t *testing.T) {
	leader := startLeaderServer(t)
	leader.elect()
	client, err := oxia.NewSyncClient(leader.address)
	require.NoError(t, err)
	defer func() { assert.NoError(t, client.Close()) }()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	keys, err := client.List(ctx, "a", "z") //nolint:staticcheck
	assert.Error(t, err)
	assert.Nil(t, keys)
}

// A call whose context ends returns, although the server has not answered it.
func TestSyncClientCancelledCallsReturn(t *testing.T) {
	for _, test := range []struct {
		name string
		call func(context.Context, oxia.SyncClient) error
	}{
		{"put", func(ctx context.Context, client oxia.SyncClient) error {
			_, _, err := client.Put(ctx, "stuck", []byte{})
			return err
		}},
		{"delete", func(ctx context.Context, client oxia.SyncClient) error {
			return client.Delete(ctx, "stuck")
		}},
		{"delete-range", func(ctx context.Context, client oxia.SyncClient) error {
			return client.DeleteRange(ctx, "stuck", "z")
		}},
		{"get", func(ctx context.Context, client oxia.SyncClient) error {
			_, _, _, err := client.Get(ctx, "stuck")
			return err
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			leader := startLeaderServer(t)
			leader.elect()
			client, err := oxia.NewSyncClient(leader.address)
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			failed := make(chan error, 1)
			go func() { failed <- test.call(ctx, client) }()
			assert.Equal(t, "stuck", leader.nextReceived(t))
			cancel()
			assert.ErrorIs(t, <-failed, context.Canceled)

			close(leader.release)
			assert.NoError(t, client.Close())
		})
	}
}

// assertGoroutinesEnd asserts that the goroutines that function started end.
func assertGoroutinesEnd(t *testing.T, function string) {
	t.Helper()

	createdBy := "created by github.com/oxia-db/oxia-client-go" + function + " in goroutine"
	assert.Eventually(t, func() bool {
		var stacks strings.Builder
		_ = pprof.Lookup("goroutine").WriteTo(&stacks, 2)
		return !strings.Contains(stacks.String(), createdBy)
	}, 10*time.Second, 10*time.Millisecond, "a goroutine started by %s did not end", function)
}
