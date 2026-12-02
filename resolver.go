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
	"errors"

	"github.com/oxia-db/oxia-client-go/internal/client"
)

// ServiceResolver resolves a service name to a set of network addresses.
//
// Resolve may be called multiple times with different endpoints and
// concurrently. Implementations must be safe for concurrent use.
// The caller owns the resolver's lifecycle.
type ServiceResolver interface {
	// Scheme returns the URI scheme handled by this resolver (e.g. "dns", "tls").
	Scheme() string

	// Resolve resolves the given endpoint and calls updater with the addresses.
	// The updater must be called at least once, and again whenever addresses change.
	// Resolve must return promptly; launch long-running work in a goroutine.
	Resolve(endpoint string, updater AddressUpdater)
}

// AddressUpdater is a callback that the ServiceResolver uses to push
// updated addresses to the underlying transport.
//
// If an error is returned, the resolver should try to resolve the
// target again. The resolver should use a backoff timer to prevent
// overloading the server with requests. If a resolver is certain that
// reresolving will not change the result, e.g. because it is
// a watch-based resolver, returned errors can be ignored.
type AddressUpdater func(addresses []string) error

// WithDialResolver configures the client to use a custom ServiceResolver
// for discovering server addresses.
func WithDialResolver(sr ServiceResolver) ClientOption {
	return clientOptionFunc(func(options client.Options) (client.Options, error) {
		if sr == nil {
			return options, errors.New("ServiceResolver must not be nil")
		}
		if sr.Scheme() == "" {
			return options, errors.New("ServiceResolver.Scheme() must not be empty")
		}
		options.Resolver = resolver{sr}
		return options, nil
	})
}

type resolver struct {
	ServiceResolver
}

func (r resolver) Resolve(endpoint string, updater func(addresses []string) error) {
	r.ServiceResolver.Resolve(endpoint, updater)
}
