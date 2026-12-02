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
	"crypto/tls"
	"crypto/x509"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	"github.com/oxia-db/oxia-client-go"
	"github.com/oxia-db/oxia-client-go/auth"
)

// newClient creates a client of the leader, until the test ends.
func newClient(t *testing.T, leader *leaderServer, options ...oxia.ClientOption) oxia.AsyncClient {
	t.Helper()

	client, err := oxia.NewAsyncClient(leader.address, options...)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	return client
}

func electedLeader(t *testing.T, options ...grpc.ServerOption) *leaderServer {
	t.Helper()

	leader := startLeaderServer(t, options...)
	leader.elect()
	return leader
}

func TestInvalidClientOptions(t *testing.T) {
	for _, test := range []struct {
		option   oxia.ClientOption
		expected error
	}{
		{oxia.WithNamespace(""), oxia.ErrInvalidOptionNamespace},
		{oxia.WithBatchLinger(-1), oxia.ErrInvalidOptionBatchLinger},
		{oxia.WithMaxRequestsPerBatch(-1), oxia.ErrInvalidOptionMaxRequestsPerBatch},
		{oxia.WithMaxRequestsPerBatch(0), oxia.ErrInvalidOptionMaxRequestsPerBatch},
		{oxia.WithRequestTimeout(-1), oxia.ErrInvalidOptionRequestTimeout},
		{oxia.WithRequestTimeout(0), oxia.ErrInvalidOptionRequestTimeout},
		{oxia.WithSessionTimeout(0), oxia.ErrInvalidOptionSessionTimeout},
		{oxia.WithIdentity(""), oxia.ErrInvalidOptionIdentity},
		{oxia.WithTLS(nil), oxia.ErrInvalidOptionTLS},
		{oxia.WithAuthentication(nil), oxia.ErrInvalidOptionAuthentication},
	} {
		_, err := oxia.NewAsyncClient("localhost:6648", test.option)
		assert.ErrorIs(t, err, test.expected)
		_, err = oxia.NewSyncClient("localhost:6648", test.option)
		assert.ErrorIs(t, err, test.expected)
	}

	_, err := oxia.NewAsyncClient("localhost:6648", oxia.WithDialResolver(nil))
	assert.ErrorContains(t, err, "must not be nil")
	_, err = oxia.NewAsyncClient("localhost:6648", oxia.WithDialResolver(noSchemeResolver{&staticResolver{}}))
	assert.ErrorContains(t, err, "must not be empty")

	// The errors of all the invalid options are reported
	_, err = oxia.NewAsyncClient("localhost:6648", oxia.WithIdentity(""), oxia.WithTLS(nil))
	assert.ErrorIs(t, err, oxia.ErrInvalidOptionIdentity)
	assert.ErrorIs(t, err, oxia.ErrInvalidOptionTLS)
}

type noSchemeResolver struct {
	*staticResolver
}

func (noSchemeResolver) Scheme() string { return "" }

func TestDialResolver(t *testing.T) {
	leader := electedLeader(t)
	client, err := oxia.NewAsyncClient("static:///service", oxia.WithDialResolver(&staticResolver{leader.address}))
	require.NoError(t, err)
	assert.NoError(t, client.Close())
}

func TestWithNamespace(t *testing.T) {
	leader := startLeaderServer(t)
	leader.namespace = "ns"
	leader.elect()
	newClient(t, leader, oxia.WithNamespace("ns"))
	assert.Equal(t, "ns", *leader.requestedNamespace.Load())

	leader = electedLeader(t)
	newClient(t, leader)
	assert.Equal(t, oxia.DefaultNamespace, *leader.requestedNamespace.Load())
}

// recordsMetrics tells if the metrics of the operations were recorded.
func recordsMetrics(t *testing.T, reader sdkmetric.Reader) bool {
	t.Helper()

	var metrics metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &metrics))
	for _, scope := range metrics.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name == "oxia_client_op" {
				return true
			}
		}
	}
	return false
}

// putRecorded puts a record, and returns once its metrics are recorded: the client
// records them after it sends the result, and before it sends the next put.
func putRecorded(t *testing.T, client oxia.AsyncClient) {
	t.Helper()

	require.NoError(t, (<-client.Put("a", nil)).Err)
	require.NoError(t, (<-client.Put("a", nil)).Err)
}

func TestWithMeterProvider(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	client := newClient(t, electedLeader(t), oxia.WithMeterProvider(provider))
	putRecorded(t, client)
	assert.True(t, recordsMetrics(t, reader))
}

// The clients record no metrics of their operations in the global provider unless
// they are told to.
func TestWithGlobalMeterProvider(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })

	for _, options := range [][]oxia.ClientOption{nil, {oxia.WithMeterProvider(nil)}} {
		client := newClient(t, electedLeader(t), options...)
		putRecorded(t, client)
		assert.False(t, recordsMetrics(t, reader))
	}

	client := newClient(t, electedLeader(t), oxia.WithGlobalMeterProvider())
	putRecorded(t, client)
	assert.True(t, recordsMetrics(t, reader))
}

func TestSessionOptions(t *testing.T) {
	leader := electedLeader(t)
	client := newClient(t, leader)
	require.NoError(t, (<-client.Put("a", nil, oxia.Ephemeral())).Err)
	session := <-leader.sessions
	assert.EqualValues(t, oxia.DefaultSessionTimeout.Milliseconds(), session.SessionTimeoutMs)
	assert.NotEmpty(t, session.ClientIdentity)

	leader = electedLeader(t)
	client = newClient(t, leader, oxia.WithIdentity("client-1"), oxia.WithSessionTimeout(5*time.Second))
	start := time.Now()
	require.NoError(t, (<-client.Put("a", nil, oxia.Ephemeral())).Err)
	session = <-leader.sessions
	assert.EqualValues(t, 5000, session.SessionTimeoutMs)
	assert.Equal(t, "client-1", session.ClientIdentity)
	// The session keep-alive defaults to a tenth of its timeout
	heartbeat := (<-leader.heartbeats).Sub(start)
	assert.GreaterOrEqual(t, heartbeat, 500*time.Millisecond)
	assert.Less(t, heartbeat, 3*time.Second)
}

func TestWithSessionKeepAliveTicker(t *testing.T) {
	leader := electedLeader(t)
	client := newClient(t, leader, oxia.WithSessionTimeout(2*time.Second),
		oxia.WithSessionKeepAliveTicker(1500*time.Millisecond))
	start := time.Now()
	require.NoError(t, (<-client.Put("a", nil, oxia.Ephemeral())).Err)
	assert.GreaterOrEqual(t, (<-leader.heartbeats).Sub(start), 1500*time.Millisecond)
}

func TestWithTLS(t *testing.T) {
	certified := httptest.NewTLSServer(nil)
	defer certified.Close()
	leader := electedLeader(t, grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: certified.TLS.Certificates, MinVersion: tls.VersionTLS12,
	})))
	roots := x509.NewCertPool()
	roots.AddCert(certified.Certificate())
	newClient(t, leader, oxia.WithTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}))
}

func TestWithAuthentication(t *testing.T) {
	leader := electedLeader(t)
	newClient(t, leader, oxia.WithAuthentication(auth.NewTokenAuthenticationWithToken("token", false)))
	assert.Equal(t, []string{"Bearer token"}, leader.metadata.Load().Get("authorization"))
}

func TestBatchOptions(t *testing.T) {
	// A full batch doesn't wait for the linger
	for _, test := range []struct {
		options  []oxia.ClientOption
		expected int
	}{
		{nil, oxia.DefaultMaxRequestsPerBatch},
		{[]oxia.ClientOption{oxia.WithMaxRequestsPerBatch(3)}, 3},
	} {
		leader := electedLeader(t)
		leader.received = make(chan string, 2*oxia.DefaultMaxRequestsPerBatch)
		client := newClient(t, leader, append(test.options, oxia.WithBatchLinger(time.Hour))...)
		for range test.expected {
			client.Put("a", nil)
		}
		assert.Equal(t, test.expected, <-leader.batches)
	}

	// The requests of a batch that isn't full wait for it
	leader := electedLeader(t)
	client := newClient(t, leader, oxia.WithBatchLinger(300*time.Millisecond))
	start := time.Now()
	client.Put("a", nil)
	require.NoError(t, (<-client.Put("b", nil)).Err)
	assert.GreaterOrEqual(t, time.Since(start), 300*time.Millisecond)
	assert.Equal(t, 2, <-leader.batches)

	// and aren't delayed without a linger
	client = newClient(t, electedLeader(t), oxia.WithBatchLinger(0))
	require.NoError(t, (<-client.Put("a", nil)).Err)
}

func TestWithRequestTimeout(t *testing.T) {
	leader := electedLeader(t)
	client := newClient(t, leader, oxia.WithRequestTimeout(200*time.Millisecond))
	start := time.Now()
	assert.Error(t, (<-client.Put("stuck", nil)).Err)
	assert.Less(t, time.Since(start), 10*time.Second)
	close(leader.release)
}

func TestInvalidPutOptions(t *testing.T) {
	client := newClient(t, electedLeader(t))
	for _, test := range []struct {
		options  []oxia.PutOption
		expected string
	}{
		{[]oxia.PutOption{oxia.SecondaryIndex("tenant/users", "email")}, "must not contain '/'"},
		{[]oxia.PutOption{oxia.SequenceKeysDeltas(1)}, "requires PartitionKey()"},
		{[]oxia.PutOption{oxia.SequenceKeysDeltas(1), oxia.PartitionKey("p"), oxia.ExpectedVersionId(1)},
			"does not allow to specify an ExpectedVersionId"},
		{[]oxia.PutOption{oxia.SequenceKeysDeltas(0, 1), oxia.PartitionKey("p")},
			"first delta in sequence keys delta must always be > 0"},
	} {
		err := (<-client.Put("a", nil, test.options...)).Err
		assert.ErrorIs(t, err, oxia.ErrInvalidOptions)
		assert.ErrorContains(t, err, test.expected)
	}

	require.NoError(t, (<-client.Put("a", nil, oxia.SecondaryIndex("tenant", "users/email"))).Err)
	require.NoError(t, (<-client.Put("a", nil, oxia.SequenceKeysDeltas(1, 0), oxia.PartitionKey("p"))).Err)
}

func ephemeralPut(client oxia.AsyncClient) <-chan error {
	result := make(chan error, 1)
	go func() { result <- (<-client.Put("a", nil, oxia.Ephemeral())).Err }()
	return result
}

func nextError(t *testing.T, errs <-chan error) error {
	t.Helper()

	select {
	case err := <-errs:
		return err
	case <-time.After(10 * time.Second):
		require.FailNow(t, "no result")
		return nil
	}
}

func TestEphemeralPutFailsWhenTheServerRefusesTheSessionTimeout(t *testing.T) {
	leader := electedLeader(t)
	leader.createSession = func(context.Context) error {
		refused, err := status.New(codes.InvalidArgument, "refused").WithDetails(
			&errdetails.ErrorInfo{Domain: "oxia.io", Reason: "INVALID_SESSION_TIMEOUT"})
		require.NoError(t, err)
		return refused.Err()
	}
	client := newClient(t, leader, oxia.WithSessionTimeout(time.Second))

	// Each put tries again
	for range 2 {
		assert.ErrorIs(t, nextError(t, ephemeralPut(client)), oxia.ErrInvalidSessionTimeout)
		<-leader.sessions
	}
}

func TestEphemeralPutFailsWhenTheClientIsClosed(t *testing.T) {
	leader := electedLeader(t)
	leader.createSession = func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	client, err := oxia.NewAsyncClient(leader.address)
	require.NoError(t, err)

	pending := ephemeralPut(client)
	<-leader.sessions
	require.NoError(t, client.Close())
	assert.ErrorIs(t, nextError(t, pending), oxia.ErrShuttingDown)
	assert.ErrorIs(t, nextError(t, ephemeralPut(client)), oxia.ErrShuttingDown)
}
