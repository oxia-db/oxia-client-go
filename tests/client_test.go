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
	"encoding/json"
	"net"
	"testing"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/oxia-db/oxia-client-go"
	"github.com/oxia-db/oxia-client-go/proto"
)

func TestNotificationTypeString(t *testing.T) {
	for notificationType, expected := range map[oxia.NotificationType]string{
		oxia.KeyCreated:           "KeyCreated",
		oxia.KeyModified:          "KeyModified",
		oxia.KeyDeleted:           "KeyDeleted",
		oxia.KeyRangeRangeDeleted: "KeyRangeRangeDeleted",
		oxia.NotificationsMissed:  "NotificationsMissed",
		oxia.NotificationType(-1): "Unknown",
	} {
		assert.Equal(t, expected, notificationType.String())
	}
}

// Keys are proto3 strings, which must be valid UTF-8. The server doesn't check
// it, so the client doesn't send a write of a key, or a range bound, that isn't.
func TestWriteKeysMustBeValidUTF8(t *testing.T) {
	leader := startLeaderServer(t)
	leader.shards = 2
	leader.elect()
	client, err := oxia.NewAsyncClient(leader.address)
	require.NoError(t, err)
	defer func() { assert.NoError(t, client.Close()) }()

	// Stored on "__oxia/term" with the natural key sorting, and on "a//" with
	// the hierarchical one. The results are there as soon as the calls return:
	// nothing was sent.
	for _, key := range []string{"\xff\xffoxia/term", "a\xff/"} {
		for _, putCh := range []<-chan oxia.PutResult{
			client.Put(key, []byte("v")),
			client.Put(key, []byte("v"), oxia.PartitionKey("pk"), oxia.SequenceKeysDeltas(1)),
		} {
			require.Len(t, putCh, 1, key)
			assert.ErrorIs(t, (<-putCh).Err, oxia.ErrInvalidOptions, key)
			_, open := <-putCh
			assert.False(t, open)
		}
		for _, errCh := range []<-chan error{
			client.Delete(key),
			client.DeleteRange(key, "z"),
			client.DeleteRange("", key),
			client.DeleteRange(key, "z", oxia.PartitionKey("pk")),
		} {
			require.Len(t, errCh, 1, key)
			assert.ErrorIs(t, <-errCh, oxia.ErrInvalidOptions, key)
			_, open := <-errCh
			assert.False(t, open)
		}
	}

	// A valid UTF-8 key is sent, whatever its characters
	require.NoError(t, (<-client.Put("ключ/日本", []byte("v"))).Err)
	require.NoError(t, <-client.Delete("ключ/日本"))
	require.NoError(t, <-client.DeleteRange("ключ", "ключ/日本"))
	// One put and one delete, and a delete range per shard
	assert.Len(t, leader.received, 4)
}

// The results have the errors of the API themselves.
func TestStatusErrors(t *testing.T) {
	leader := startLeaderServer(t)
	expected := map[string]error{
		"version":  oxia.ErrUnexpectedVersionId,
		"missing":  oxia.ErrKeyNotFound,
		"argument": oxia.ErrInvalidOptions,
		"session":  oxia.ErrUnknownStatus,
	}
	leader.statuses = map[string]proto.Status{
		"version":  proto.Status_UNEXPECTED_VERSION_ID,
		"missing":  proto.Status_KEY_NOT_FOUND,
		"argument": proto.Status_INVALID_ARGUMENT,
		"session":  proto.Status_SESSION_DOES_NOT_EXIST,
	}
	leader.elect()
	client, err := oxia.NewAsyncClient(leader.address)
	require.NoError(t, err)
	defer func() { assert.NoError(t, client.Close()) }()

	for key, expectedErr := range expected {
		assert.Equal(t, oxia.PutResult{Err: expectedErr}, <-client.Put(key, []byte("v")))
		assert.Equal(t, oxia.GetResult{Err: expectedErr}, <-client.Get(key))
		assert.Same(t, expectedErr, <-client.Delete(key))
	}
}

// The server doesn't tell that it includes the end of the range.
func TestEndInclusiveUnsupportedError(t *testing.T) {
	leader := startLeaderServer(t)
	leader.keys = map[int64][]string{0: {"a"}}
	leader.elect()
	client, err := oxia.NewAsyncClient(leader.address)
	require.NoError(t, err)
	defer func() { assert.NoError(t, client.Close()) }()

	list := <-client.List(t.Context(), "a", "z", oxia.EndInclusive()) //nolint:staticcheck
	assert.Same(t, oxia.ErrEndInclusiveUnsupported, list.Err)
	scan := <-client.RangeScan(t.Context(), "a", "z", oxia.EndInclusive())
	assert.Same(t, oxia.ErrEndInclusiveUnsupported, scan.Err)

	// The option doesn't apply to a get
	assert.NoError(t, (<-client.Get("a", oxia.EndInclusive(), oxia.ShowInternalKeys(true))).Err)
}

func TestNotificationsOfTheServer(t *testing.T) {
	leader := startLeaderServer(t)
	leader.notifications = make(chan *proto.NotificationBatch, 1)
	leader.elect()
	client, err := oxia.NewAsyncClient(leader.address)
	require.NoError(t, err)
	defer func() { assert.NoError(t, client.Close()) }()
	notifications, err := client.GetNotifications()
	require.NoError(t, err)

	leader.notifications <- &proto.NotificationBatch{Offset: 1, Notifications: []*proto.NotificationEntry{
		{Key: new("a"), Value: &proto.Notification{Type: proto.NotificationType_KEY_CREATED, VersionId: new(int64(4))}},
		{Key: new("b"), Value: &proto.Notification{Type: proto.NotificationType_KEY_MODIFIED, VersionId: new(int64(5))}},
		{Key: new("c"), Value: &proto.Notification{Type: proto.NotificationType_KEY_DELETED}},
		{Key: new("d"), Value: &proto.Notification{Type: proto.NotificationType_KEY_RANGE_DELETED, KeyRangeLast: new("e")}},
	}}
	for _, expected := range []*oxia.Notification{
		{Type: oxia.KeyCreated, Key: "a", VersionId: 4},
		{Type: oxia.KeyModified, Key: "b", VersionId: 5},
		{Type: oxia.KeyDeleted, Key: "c", VersionId: -1},
		{Type: oxia.KeyRangeRangeDeleted, Key: "d", VersionId: -1, KeyRangeEnd: "e"},
	} {
		assert.Equal(t, expected, <-notifications.Ch())
	}
}

// A newer server can send a type of notification that the client doesn't know: any
// record can have changed, and the subscription continues.
func TestNotificationOfUnknownType(t *testing.T) {
	leader := electedLeader(t)
	leader.notifications = make(chan *proto.NotificationBatch, 2)
	client := newClient(t, leader)
	notifications, err := client.GetNotifications()
	require.NoError(t, err)

	unknown, known := "unknown", "known"
	leader.notifications <- &proto.NotificationBatch{Offset: 1, Notifications: []*proto.NotificationEntry{
		{Key: &unknown, Value: &proto.Notification{Type: 100, VersionId: new(int64)}},
	}}
	leader.notifications <- &proto.NotificationBatch{Offset: 2, Notifications: []*proto.NotificationEntry{
		{Key: &known, Value: &proto.Notification{VersionId: new(int64)}},
	}}

	assert.Equal(t, &oxia.Notification{Type: oxia.NotificationsMissed, VersionId: -1}, <-notifications.Ch())
	assert.Equal(t, &oxia.Notification{Type: oxia.KeyCreated, Key: known}, <-notifications.Ch())
}

type otherClient struct {
	oxia.SyncClient
}

func TestNewCacheRequiresTheClientImplementation(t *testing.T) {
	_, err := oxia.NewCache[string](&otherClient{}, json.Marshal, json.Unmarshal)
	assert.ErrorContains(t, err, "Invalid client implementation")
}

func TestNewCacheFailsWithoutNotifications(t *testing.T) {
	leader := startLeaderServer(t)
	leader.elect()
	client, err := oxia.NewSyncClient(leader.address)
	require.NoError(t, err)

	_, err = oxia.NewCache[string](client, json.Marshal, json.Unmarshal)
	assert.ErrorContains(t, err, "failed to create notifications client")
	assert.Equal(t, codes.Unimplemented, status.Code(errors.Cause(err)))
	assert.NoError(t, client.Close())
}

// The caches of a client share its subscription to the notifications.
func TestNewCacheSharesTheNotifications(t *testing.T) {
	leader := startLeaderServer(t)
	leader.notifications = make(chan *proto.NotificationBatch)
	leader.elect()
	client, err := oxia.NewSyncClient(leader.address)
	require.NoError(t, err)

	_, err = oxia.NewCache[string](client, json.Marshal, json.Unmarshal)
	require.NoError(t, err)
	_, err = oxia.NewCache[int](client, json.Marshal, json.Unmarshal)
	require.NoError(t, err)
	assert.EqualValues(t, 1, leader.subscriptions.Load())
	assert.NoError(t, client.Close())
}

func TestGetNotificationsFails(t *testing.T) {
	leader := startLeaderServer(t)
	leader.elect()
	asyncClient, err := oxia.NewAsyncClient(leader.address)
	require.NoError(t, err)
	defer func() { assert.NoError(t, asyncClient.Close()) }()

	notifications, err := asyncClient.GetNotifications()
	assert.ErrorContains(t, err, "Failed to create notification stream")
	assert.Equal(t, codes.Unimplemented, status.Code(errors.Cause(err)))
	assert.Nil(t, notifications)
}

type splitShardServer struct {
	proto.UnimplementedOxiaAdminServer
	err error
}

func (s *splitShardServer) SplitShard(context.Context, *proto.SplitShardRequest) (*proto.SplitShardResponse, error) {
	return &proto.SplitShardResponse{LeftChildShard: 2, RightChildShard: 3}, s.err
}

func TestAdminClientSplitShard(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := &splitShardServer{}
	grpcServer := grpc.NewServer()
	proto.RegisterOxiaAdminServer(grpcServer, server)
	go func() { _ = grpcServer.Serve(listener) }()
	defer grpcServer.Stop()
	admin, err := oxia.NewAdminClient(listener.Addr().String(), nil, nil)
	require.NoError(t, err)
	defer func() { assert.NoError(t, admin.Close()) }()

	assert.Equal(t, &oxia.SplitShardResult{LeftChildShardId: 2, RightChildShardId: 3},
		admin.SplitShard(t.Context(), "ns", 1, nil))

	for code, expected := range map[codes.Code]error{
		codes.PermissionDenied: oxia.ErrUnauthorized,
		codes.Unauthenticated:  oxia.ErrUnauthenticated,
		codes.Internal:         oxia.ErrUnknown,
	} {
		server.err = status.Error(code, "failed")
		result := admin.SplitShard(t.Context(), "ns", 1, nil)
		assert.ErrorIs(t, result.Error, expected)
		assert.ErrorContains(t, result.Error, expected.Error()+": ")
		assert.Zero(t, result.LeftChildShardId)
		assert.Zero(t, result.RightChildShardId)
	}
}
