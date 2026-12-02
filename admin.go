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
	"crypto/tls"
	"io"

	"github.com/oxia-db/oxia-client-go/auth"
	"github.com/oxia-db/oxia-client-go/internal/client"
	"github.com/oxia-db/oxia-client-go/proto"
)

// AdminClient manages an Oxia cluster: its data servers, its namespaces and
// their shards. It talks to the admin API of the coordinator, and follows the
// redirects to the coordinator that is the leader.
//
// It can be shared across goroutines. Each call takes at most 30 seconds, or
// less if its context is done before.
//
// The errors match [ErrUnauthorized] or [ErrUnauthenticated] when the
// coordinator refuses the caller, and [ErrUnknown] otherwise. They wrap the
// gRPC error of the coordinator: use status.Code of google.golang.org/grpc/status
// to tell, for example, codes.NotFound from codes.AlreadyExists.
type AdminClient interface {
	// Closer closes the connections of the client.
	io.Closer

	// ListDataServers returns the data servers of the cluster, with their
	// configuration and their status. It includes the deleted data servers that
	// are draining, or drained and not confirmed yet with DrainedDataServer:
	// only their name and status are set.
	ListDataServers(ctx context.Context) ([]*proto.DataServerView, error)

	// GetDataServer returns the configuration and the status of the data server
	// with the given name. It fails with codes.NotFound if there is none.
	GetDataServer(ctx context.Context, dataServer string) (*proto.DataServerView, error)

	// CreateDataServer adds a data server to the cluster, and returns it. The
	// identity must have a name, a public address and an internal address.
	//
	// It fails with codes.AlreadyExists if the name is taken, also by a deleted
	// data server whose drain isn't confirmed yet with DrainedDataServer.
	CreateDataServer(ctx context.Context, dataServer *proto.DataServer) (*proto.DataServer, error)

	// PatchDataServer changes the data server that has the name in the identity,
	// and returns the result. The empty addresses and the nil labels are left
	// unchanged, and the labels that are set replace all the previous ones.
	//
	// It fails with codes.NotFound if the data server doesn't exist.
	PatchDataServer(ctx context.Context, dataServer *proto.DataServer) (*proto.DataServer, error)

	// DeleteDataServer removes the data server with the given name from the
	// configuration, and returns it. The data server is then drained in the
	// background: GetDataServer reports the progress, and DrainedDataServer
	// confirms the end.
	//
	// It fails with codes.NotFound if the data server doesn't exist, and with
	// codes.FailedPrecondition if fewer data servers would be left than the
	// replication factor of a namespace.
	DeleteDataServer(ctx context.Context, dataServer string) (*proto.DataServer, error)

	// DrainedDataServer confirms the drain of a deleted data server, once its
	// state is DATA_SERVER_STATE_DRAINED and it is shut down. The coordinator
	// forgets the data server, and its name is free for a new one, which must
	// start with an empty disk.
	//
	// It fails with codes.NotFound if the data server doesn't exist or is
	// already forgotten, and with codes.FailedPrecondition if it is still in the
	// configuration or isn't drained yet.
	DrainedDataServer(ctx context.Context, dataServer string) error

	// CreateNamespace adds a namespace to the cluster, and returns it. Its name,
	// initial shard count, replication factor and key sorting ("natural" or
	// "hierarchical") are required, and its anti-affinities can't be set. The
	// shards are created in the background: GetNamespace reports their status.
	//
	// It fails with codes.AlreadyExists if the namespace exists, and with
	// codes.FailedPrecondition if the replication factor is larger than the
	// number of data servers.
	CreateNamespace(ctx context.Context, namespace *proto.Namespace) (*proto.Namespace, error)

	// PatchNamespace changes the namespace that has the given name, and returns
	// the result. Only the replication factor and whether the notifications are
	// enabled can be changed: they are left unchanged when they aren't set, and
	// it fails with codes.InvalidArgument when the initial shard count, the key
	// sorting or the anti-affinities are set.
	//
	// It fails with codes.NotFound if the namespace doesn't exist, and with
	// codes.FailedPrecondition if the replication factor is larger than the
	// number of data servers.
	PatchNamespace(ctx context.Context, namespace *proto.Namespace) (*proto.Namespace, error)

	// DeleteNamespace removes the namespace with the given name from the
	// configuration, and returns it. Its shards, with all their records, are
	// deleted in the background.
	//
	// It fails with codes.NotFound if the namespace doesn't exist.
	DeleteNamespace(ctx context.Context, namespace string) (*proto.Namespace, error)

	// ListNamespaces returns the namespaces of the cluster, with their
	// configuration and their status, in no particular order.
	ListNamespaces(ctx context.Context) ([]*proto.NamespaceView, error)

	// GetNamespace returns the configuration and the status of the namespace
	// with the given name. It fails with codes.NotFound if there is none.
	GetNamespace(ctx context.Context, namespace string) (*proto.NamespaceView, error)

	// SplitShard starts to split a shard of a namespace in two, and returns the
	// ids of the shards that will replace it without waiting for the end of the
	// split: GetNamespace reports the progress.
	//
	// The left shard takes the hashes up to splitPoint, included, and the right
	// shard takes the others. splitPoint must be in the hash range of the shard,
	// below its maximum. A nil splitPoint splits the range in the middle.
	//
	// The result is never nil. Its Error field has the error, if any.
	SplitShard(ctx context.Context, namespace string, shardId int64, splitPoint *uint32) *SplitShardResult
}

// NewAdminClient creates a client of the admin API of the coordinator at
// adminAddr, given as host:port. The coordinator listens on port 6651 by
// default.
//
// A nil tlsConf connects without TLS, unless adminAddr starts with "tls://". A
// nil authentication sends no credentials.
//
// It doesn't connect: the errors of the connection are returned by the calls.
func NewAdminClient(adminAddr string, tlsConf *tls.Config, authentication auth.Authentication) (AdminClient, error) {
	return client.NewAdminClient(adminAddr, tlsConf, authentication)
}
