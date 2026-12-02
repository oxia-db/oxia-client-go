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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/oxia-db/oxia-client-go"
	"github.com/oxia-db/oxia-client-go/auth"
)

func TestClientWithDialResolver(t *testing.T) {
	server, err := newStandalone(t, newConfig())
	require.NoError(t, err)

	client, err := oxia.NewSyncClient("static:///"+server.ServiceAddr(),
		oxia.WithDialResolver(&staticResolver{server.ServiceAddr()}))
	require.NoError(t, err)
	assert.NoError(t, client.Close())
}

func TestClientWithDizzyShardManager(t *testing.T) {
	server, err := newStandalone(t, newConfig())
	require.NoError(t, err)

	client, err := oxia.NewSyncClient(server.ServiceAddr(),
		oxia.WithFailureInjection([]oxia.Failure{oxia.DizzyShardManager}))
	require.NoError(t, err)
	defer func() { assert.NoError(t, client.Close()) }()

	_, _, err = client.Put(t.Context(), "/key", []byte("value"))
	require.NoError(t, err)
	_, value, _, err := client.Get(t.Context(), "/key")
	require.NoError(t, err)
	assert.Equal(t, []byte("value"), value)
}

func TestClientNamespaceNotFound(t *testing.T) {
	server, err := newStandalone(t, newConfig())
	require.NoError(t, err)

	_, err = oxia.NewSyncClient(server.ServiceAddr(), oxia.WithNamespace("missing"))
	assert.ErrorIs(t, err, oxia.ErrNamespaceNotFound)
}

type staticResolver struct {
	address string
}

func (*staticResolver) Scheme() string { return "static" }

func (r *staticResolver) Resolve(_ string, updater oxia.AddressUpdater) {
	_ = updater([]string{r.address})
}

func TestClientOptions(t *testing.T) {
	server, err := newStandalone(t, newConfig())
	require.NoError(t, err)

	for _, option := range []oxia.ClientOption{
		oxia.WithMeterProvider(noop.NewMeterProvider()),
		oxia.WithGlobalMeterProvider(),
		oxia.WithMaxRequestsPerBatch(10),
		oxia.WithAuthentication(auth.NewTokenAuthenticationWithToken("token", false)),
	} {
		client, err := oxia.NewSyncClient(server.ServiceAddr(), option)
		require.NoError(t, err)
		assert.NoError(t, client.Close())
	}

	_, err = oxia.NewSyncClient(server.ServiceAddr(), oxia.WithTLS(nil))
	assert.ErrorIs(t, err, oxia.ErrInvalidOptionTLS)
}

func TestNewAdminClient(t *testing.T) {
	admin, err := oxia.NewAdminClient("localhost:6651", nil, nil)
	require.NoError(t, err)
	assert.NoError(t, admin.Close())
}
