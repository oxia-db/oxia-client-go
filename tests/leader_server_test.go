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
	"io"
	"math"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/oxia-db/oxia-client-go"
	"github.com/oxia-db/oxia-client-go/proto"
)

// leaderServer leads the shards of the default namespace, one by default, once elected. It
// reports the keys of the writes it receives, and it answers the write of the
// key "stuck" only once released.
type leaderServer struct {
	proto.UnimplementedOxiaClientServer
	address  string
	elected  chan struct{}
	received chan string
	release  chan struct{}
	shards   int64
	// The namespace of the shards
	namespace string
	// The metadata and the namespace of the last shard assignments request
	metadata           atomic.Pointer[metadata.MD]
	requestedNamespace atomic.Pointer[string]
	// The number of puts of each write request
	batches chan int
	// The statuses that the operations on the keys answer, and OK by default
	statuses map[string]proto.Status
	// The requests of the sessions
	sessions chan *proto.CreateSessionRequest
	// Answers the creation of the sessions, if set
	createSession func(ctx context.Context) error
	heartbeats    chan time.Time
	// The notifications that the subscriptions receive, if enabled
	notifications chan *proto.NotificationBatch
	subscriptions atomic.Int64
	// The keys and the errors that the lists of the shards answer
	keys map[int64][]string
	errs map[int64]error
}

func startLeaderServer(t *testing.T, options ...grpc.ServerOption) *leaderServer {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := &leaderServer{
		address:  listener.Addr().String(),
		elected:  make(chan struct{}),
		received: make(chan string, 100),
		release:  make(chan struct{}),
		shards:   1,

		namespace:  oxia.DefaultNamespace,
		batches:    make(chan int, 100),
		sessions:   make(chan *proto.CreateSessionRequest, 10),
		heartbeats: make(chan time.Time, 100),
	}
	server := grpc.NewServer(options...)
	proto.RegisterOxiaClientServer(server, s)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return s
}

// elect makes the server the leader of the shard in the shard assignments.
func (s *leaderServer) elect() {
	close(s.elected)
}

func (s *leaderServer) GetShardAssignments(request *proto.ShardAssignmentsRequest,
	stream proto.OxiaClient_GetShardAssignmentsServer) error {
	md, _ := metadata.FromIncomingContext(stream.Context())
	s.metadata.Store(&md)
	s.requestedNamespace.Store(&request.Namespace)
	select {
	case <-s.elected:
	default:
		if err := stream.Send(s.assignments("")); err != nil {
			return err
		}
		select {
		case <-s.elected:
		case <-stream.Context().Done():
			return nil
		}
	}
	if err := stream.Send(s.assignments(s.address)); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

func (s *leaderServer) assignments(leader string) *proto.ShardAssignments {
	var assignments []*proto.ShardAssignment
	size := uint32(math.MaxUint32 / s.shards)
	for shardId := range s.shards {
		hashRange := &proto.Int32HashRange{
			MinHashInclusive: uint32(shardId) * size,
			MaxHashInclusive: uint32(shardId+1)*size - 1,
		}
		if shardId == s.shards-1 {
			hashRange.MaxHashInclusive = math.MaxUint32
		}
		assignments = append(assignments, &proto.ShardAssignment{
			Shard:           shardId,
			Leader:          leader,
			ShardBoundaries: &proto.ShardAssignment_Int32HashRange{Int32HashRange: hashRange},
		})
	}
	return &proto.ShardAssignments{
		Namespaces: map[string]*proto.NamespaceShardsAssignment{
			s.namespace: {Assignments: assignments, ShardKeyRouter: proto.ShardKeyRouter_XXHASH3},
		},
	}
}

func (s *leaderServer) List(request *proto.ListRequest, stream proto.OxiaClient_ListServer) error {
	for _, key := range s.keys[request.GetShard()] {
		if err := stream.Send(&proto.ListResponse{Keys: []string{key}}); err != nil {
			return err
		}
	}
	return s.errs[request.GetShard()]
}

func (s *leaderServer) WriteStream(stream proto.OxiaClient_WriteStreamServer) error {
	for {
		request, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		response := &proto.WriteResponse{}
		if len(request.Puts) > 0 {
			s.batches <- len(request.Puts)
		}
		for _, put := range request.Puts {
			if err := s.receive(stream.Context(), put.Key); err != nil {
				return err
			}
			response.Puts = append(response.Puts, &proto.PutResponse{Status: s.statuses[put.Key], Version: &proto.Version{}})
		}
		for _, del := range request.Deletes {
			if err := s.receive(stream.Context(), del.Key); err != nil {
				return err
			}
			response.Deletes = append(response.Deletes, &proto.DeleteResponse{Status: s.statuses[del.Key]})
		}
		for _, deleteRange := range request.DeleteRanges {
			if err := s.receive(stream.Context(), deleteRange.StartInclusive); err != nil {
				return err
			}
			response.DeleteRanges = append(response.DeleteRanges, &proto.DeleteRangeResponse{})
		}
		if err := stream.Send(response); err != nil {
			return err
		}
	}
}

func (s *leaderServer) receive(ctx context.Context, key string) error {
	s.received <- key
	if key != "stuck" {
		return nil
	}
	select {
	case <-s.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *leaderServer) nextReceived(t *testing.T) string {
	t.Helper()

	select {
	case key := <-s.received:
		return key
	case <-time.After(10 * time.Second):
		assert.Fail(t, "the leader did not receive a write")
		return ""
	}
}

// The read of the key "stuck" isn't answered until it is released, either.
func (s *leaderServer) Read(request *proto.ReadRequest, stream proto.OxiaClient_ReadServer) error {
	response := &proto.ReadResponse{}
	for _, get := range request.Gets {
		if get.Key == "stuck" {
			if err := s.receive(stream.Context(), get.Key); err != nil {
				return err
			}
		}
		response.Gets = append(response.Gets, &proto.GetResponse{Status: s.statuses[get.Key], Version: &proto.Version{}})
	}
	return stream.Send(response)
}

func (*leaderServer) RangeScan(_ *proto.RangeScanRequest, stream proto.OxiaClient_RangeScanServer) error {
	return stream.Send(&proto.RangeScanResponse{})
}

func (s *leaderServer) CreateSession(ctx context.Context, request *proto.CreateSessionRequest) (
	*proto.CreateSessionResponse, error) {
	s.sessions <- request
	if s.createSession != nil {
		if err := s.createSession(ctx); err != nil {
			return nil, err
		}
	}
	return &proto.CreateSessionResponse{SessionId: 1}, nil
}

func (s *leaderServer) KeepAlive(context.Context, *proto.SessionHeartbeat) (*proto.KeepAliveResponse, error) {
	s.heartbeats <- time.Now()
	return &proto.KeepAliveResponse{}, nil
}

func (*leaderServer) CloseSession(context.Context, *proto.CloseSessionRequest) (*proto.CloseSessionResponse, error) {
	return &proto.CloseSessionResponse{}, nil
}

func (s *leaderServer) GetNotifications(_ *proto.NotificationsRequest, stream proto.OxiaClient_GetNotificationsServer) error {
	if s.notifications == nil {
		return status.Error(codes.Unimplemented, "notifications not enabled")
	}
	s.subscriptions.Add(1)
	if err := stream.Send(&proto.NotificationBatch{}); err != nil {
		return err
	}
	for {
		select {
		case batch := <-s.notifications:
			if err := stream.Send(batch); err != nil {
				return err
			}
		case <-stream.Context().Done():
			return nil
		}
	}
}
