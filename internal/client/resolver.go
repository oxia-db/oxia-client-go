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

package client

import (
	"google.golang.org/grpc/resolver"
)

// ServiceResolver resolves a service name to a set of network addresses, and
// passes them to updater.
type ServiceResolver interface {
	Scheme() string
	Resolve(endpoint string, updater func(addresses []string) error)
}

// grpcResolverBuilder adapts a ServiceResolver to the gRPC
// resolver.Builder interface.
type grpcResolverBuilder struct {
	sr ServiceResolver
}

func (b *grpcResolverBuilder) Build(
	target resolver.Target,
	cc resolver.ClientConn,
	_ resolver.BuildOptions,
) (resolver.Resolver, error) {
	b.sr.Resolve(target.Endpoint(), func(addresses []string) error {
		addrs := make([]resolver.Address, len(addresses))
		for i, addr := range addresses {
			addrs[i] = resolver.Address{Addr: addr}
		}
		return cc.UpdateState(resolver.State{Addresses: addrs})
	})
	return &grpcResolver{}, nil
}

func (b *grpcResolverBuilder) Scheme() string {
	return b.sr.Scheme()
}

// grpcResolver is a no-op resolver that satisfies the gRPC interface.
// All address updates are pushed by the ServiceResolver via the updater
// callback set up in Build.
type grpcResolver struct{}

func (*grpcResolver) ResolveNow(_ resolver.ResolveNowOptions) {}

func (*grpcResolver) Close() {}
