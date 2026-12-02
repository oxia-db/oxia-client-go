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

import "github.com/oxia-db/oxia-client-go/internal/client"

// ServiceResolver resolves the addresses of the servers that the client connects
// to. See [WithDialResolver].
//
// The caller owns the lifecycle of the resolver: closing the client doesn't stop
// it. Its methods can be called concurrently.
type ServiceResolver interface {
	// Scheme returns the scheme of the addresses that the resolver handles, such
	// as "my-resolver" for "my-resolver:///my-endpoint". It must not be empty.
	Scheme() string

	// Resolve resolves an endpoint, which is the address without its scheme, and
	// calls updater with the host:port addresses. It must call updater at least
	// once, and again whenever the addresses change.
	//
	// It is called for each connection, possibly with different endpoints. It
	// must return promptly: do the long work in a goroutine.
	Resolve(endpoint string, updater AddressUpdater)
}

// AddressUpdater is the function that a [ServiceResolver] calls with the current
// host:port addresses of an endpoint. Each call replaces the previous addresses.
//
// When it returns an error, the resolver should resolve the endpoint again, with
// a backoff to not overload the server. A resolver for which that would not
// change the result, such as one that watches the addresses, can ignore the
// error.
//
//	type AddressUpdater func(addresses []string) error
type AddressUpdater = client.AddressUpdater

// WithDialResolver makes the client resolve the addresses that have the scheme
// of sr with it. It applies to the service address, and to the addresses that
// the servers report.
//
// sr must not be nil, and its scheme must not be empty.
func WithDialResolver(sr ServiceResolver) ClientOption {
	return client.WithDialResolver(sr)
}
