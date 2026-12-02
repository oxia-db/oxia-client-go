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

package oxia

import (
	"context"
	"net"
	"testing"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/oxia-db/oxia-client-go/internal/client"
	"github.com/oxia-db/oxia-client-go/proto"
)

func TestNotificationTypeString(t *testing.T) {
	for notificationType, expected := range map[NotificationType]string{
		KeyCreated:           "KeyCreated",
		KeyModified:          "KeyModified",
		KeyDeleted:           "KeyDeleted",
		KeyRangeRangeDeleted: "KeyRangeRangeDeleted",
		NotificationsMissed:  "NotificationsMissed",
		NotificationType(-1): "Unknown",
	} {
		assert.Equal(t, expected, notificationType.String())
	}
}

// Keys are proto3 strings, which must be valid UTF-8. The server doesn't check
// it, so the client doesn't send a write of a key, or a range bound, that isn't.
func TestWriteKeysMustBeValidUTF8(t *testing.T) {
	// Sending a write would panic
	invalid := &asyncClient{}

	// Stored on "__oxia/term" with the natural key sorting, and on "a//" with
	// the hierarchical one. The results are there as soon as the calls return:
	// nothing was sent.
	for _, key := range []string{"\xff\xffoxia/term", "a\xff/"} {
		for _, putCh := range []<-chan PutResult{
			invalid.Put(key, []byte("v")),
			invalid.Put(key, []byte("v"), PartitionKey("pk"), SequenceKeysDeltas(1)),
		} {
			require.Len(t, putCh, 1, key)
			assert.ErrorIs(t, (<-putCh).Err, ErrInvalidOptions, key)
			_, open := <-putCh
			assert.False(t, open)
		}
		for _, errCh := range []<-chan error{
			invalid.Delete(key),
			invalid.DeleteRange(key, "z"),
			invalid.DeleteRange("", key),
			invalid.DeleteRange(key, "z", PartitionKey("pk")),
		} {
			require.Len(t, errCh, 1, key)
			assert.ErrorIs(t, <-errCh, ErrInvalidOptions, key)
			_, open := <-errCh
			assert.False(t, open)
		}
	}

	// A valid UTF-8 key is sent, whatever its characters
	leader := startLeaderServer(t)
	leader.shards = 2
	leader.elect()
	valid, err := NewAsyncClient(leader.address)
	require.NoError(t, err)
	defer func() { assert.NoError(t, valid.Close()) }()
	require.NoError(t, (<-valid.Put("ключ/日本", []byte("v"))).Err)
	require.NoError(t, <-valid.Delete("ключ/日本"))
	require.NoError(t, <-valid.DeleteRange("ключ", "ключ/日本"))
	// One put and one delete, and a delete range per shard
	assert.Len(t, leader.received, 4)
}

// The results have the errors of the API themselves.
func TestStatusErrors(t *testing.T) {
	for protoStatus, expected := range map[proto.Status]error{
		proto.Status_UNEXPECTED_VERSION_ID:  ErrUnexpectedVersionId,
		proto.Status_KEY_NOT_FOUND:          ErrKeyNotFound,
		proto.Status_INVALID_ARGUMENT:       ErrInvalidOptions,
		proto.Status_SESSION_DOES_NOT_EXIST: ErrUnknownStatus,
	} {
		assert.Equal(t, PutResult{Err: expected}, toPutResult("key", &proto.PutResponse{Status: protoStatus}, nil))
		assert.Equal(t, GetResult{Err: expected}, toGetResult("key", &proto.GetResponse{Status: protoStatus}, nil))
		assert.Same(t, expected, toError(protoStatus))
	}
}

func TestEndInclusiveUnsupportedError(t *testing.T) {
	assert.Same(t, ErrEndInclusiveUnsupported, toListResult(nil, client.ErrEndInclusiveUnsupported).Err)
	assert.Same(t, ErrEndInclusiveUnsupported, toGetResult("", nil, client.ErrEndInclusiveUnsupported).Err)

	failure := errors.New("failure")
	assert.Same(t, failure, toListResult(nil, failure).Err)
	assert.Same(t, failure, toGetResult("", nil, failure).Err)
	assert.Same(t, failure, toPutResult("", nil, failure).Err)
}

func TestToNotification(t *testing.T) {
	for protoType, expected := range map[proto.NotificationType]NotificationType{
		proto.NotificationType_KEY_CREATED:       KeyCreated,
		proto.NotificationType_KEY_MODIFIED:      KeyModified,
		proto.NotificationType_KEY_DELETED:       KeyDeleted,
		proto.NotificationType_KEY_RANGE_DELETED: KeyRangeRangeDeleted,
	} {
		assert.Equal(t, expected, toNotificationType(protoType))
	}
	assert.PanicsWithValue(t, "Invalid notification type", func() {
		toNotificationType(proto.NotificationType(100))
	})

	assert.Equal(t, &Notification{Type: NotificationsMissed, VersionId: -1}, toNotification("", nil))
	assert.Equal(t, &Notification{Type: KeyModified, Key: "a", VersionId: 5},
		toNotification("a", &proto.Notification{Type: proto.NotificationType_KEY_MODIFIED, VersionId: new(int64(5))}))
	assert.Equal(t, &Notification{Type: KeyRangeRangeDeleted, Key: "a", VersionId: -1, KeyRangeEnd: "b"},
		toNotification("a", &proto.Notification{Type: proto.NotificationType_KEY_RANGE_DELETED, KeyRangeLast: new("b")}))
}

func TestGetNotificationsFails(t *testing.T) {
	leader := startLeaderServer(t)
	leader.elect()
	asyncClient, err := NewAsyncClient(leader.address)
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
	admin, err := NewAdminClient(listener.Addr().String(), nil, nil)
	require.NoError(t, err)
	defer func() { assert.NoError(t, admin.Close()) }()

	assert.Equal(t, &SplitShardResult{LeftChildShardId: 2, RightChildShardId: 3},
		admin.SplitShard(t.Context(), "ns", 1, nil))

	for code, expected := range map[codes.Code]error{
		codes.PermissionDenied: ErrUnauthorized,
		codes.Unauthenticated:  ErrUnauthenticated,
		codes.Internal:         ErrUnknown,
	} {
		server.err = status.Error(code, "failed")
		result := admin.SplitShard(t.Context(), "ns", 1, nil)
		assert.ErrorIs(t, result.Error, expected)
		assert.ErrorContains(t, result.Error, expected.Error()+": ")
		assert.Zero(t, result.LeftChildShardId)
		assert.Zero(t, result.RightChildShardId)
	}
}

type dialResolver struct {
	address   string
	endpoints []string
}

func (*dialResolver) Scheme() string { return "test" }

func (r *dialResolver) Resolve(endpoint string, updater AddressUpdater) {
	r.endpoints = append(r.endpoints, endpoint)
	_ = updater([]string{r.address})
}

func TestClientDialResolver(t *testing.T) {
	r := &dialResolver{address: "a:1"}
	var resolved []string
	resolver{r}.Resolve("service", func(addresses []string) error {
		resolved = addresses
		return nil
	})
	assert.Equal(t, []string{"service"}, r.endpoints)
	assert.Equal(t, []string{"a:1"}, resolved)
}
