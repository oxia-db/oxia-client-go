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
	"crypto/tls"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/oxia-db/oxia-client-go/auth"
	"github.com/oxia-db/oxia-client-go/internal/client"
)

// BaseOption is an option that applies to all the client operations.
type BaseOption = client.BaseOption

// PartitionKey overrides the partition routing with the specified `partitionKey` instead
// of the regular record key.
// Records with the same partitionKey will always be guaranteed to be co-located in the
// same Oxia shard.
func PartitionKey(partitionKey string) BaseOption {
	return client.PartitionKey(partitionKey)
}

// ClientOption is an interface for applying Oxia client options.
type ClientOption = client.ClientOption

// WithNamespace set the Oxia namespace to be used for this client.
// If not set, the client will be using the `default` namespace.
func WithNamespace(namespace string) ClientOption {
	return client.WithNamespace(namespace)
}

// WithBatchLinger defines how long the batcher will wait before sending a batched request. The value must be greater
// than or equal to zero. A value of zero will disable linger, effectively disabling batching.
func WithBatchLinger(batchLinger time.Duration) ClientOption {
	return client.WithBatchLinger(batchLinger)
}

// WithMaxRequestsPerBatch defines how many individual requests a batch can contain before the batched request is sent.
// The value must be greater than zero. A value of one will effectively disable batching.
func WithMaxRequestsPerBatch(maxRequestsPerBatch int) ClientOption {
	return client.WithMaxRequestsPerBatch(maxRequestsPerBatch)
}

func WithRequestTimeout(requestTimeout time.Duration) ClientOption {
	return client.WithRequestTimeout(requestTimeout)
}

func WithMeterProvider(meterProvider metric.MeterProvider) ClientOption {
	return client.WithMeterProvider(meterProvider)
}

// WithGlobalMeterProvider instructs the Oxia client to use the global OpenTelemetry MeterProvider.
func WithGlobalMeterProvider() ClientOption {
	return client.WithGlobalMeterProvider()
}

// WithSessionTimeout specifies the session timeout to.
func WithSessionTimeout(sessionTimeout time.Duration) ClientOption {
	return client.WithSessionTimeout(sessionTimeout)
}

func WithIdentity(identity string) ClientOption {
	return client.WithIdentity(identity)
}

func WithTLS(tlsConf *tls.Config) ClientOption {
	return client.WithTLS(tlsConf)
}

func WithAuthentication(authentication auth.Authentication) ClientOption {
	return client.WithAuthentication(authentication)
}

func WithFailureInjection(failures []Failure) ClientOption {
	return client.WithFailureInjection(failures)
}

// WithSessionKeepAliveTicker is an internal API used to control the duration
// of the session keep-alive ticker. This is for experimental use only.
func WithSessionKeepAliveTicker(ticker time.Duration) ClientOption {
	return client.WithSessionKeepAliveTicker(ticker)
}

// GetOption represents an option for the [SyncClient.Get] operation.
type GetOption = client.GetOption

// ComparisonEqual sets the Get() operation to compare the stored key for equality.
func ComparisonEqual() GetOption {
	return client.ComparisonEqual()
}

// ComparisonFloor option will make the get operation to search for the record whose
// key is the highest key <= to the supplied key.
func ComparisonFloor() GetOption {
	return client.ComparisonFloor()
}

// ComparisonCeiling option will make the get operation to search for the record whose
// key is the lowest key >= to the supplied key.
func ComparisonCeiling() GetOption {
	return client.ComparisonCeiling()
}

// ComparisonLower option will make the get operation to search for the record whose
// key is strictly < to the supplied key.
func ComparisonLower() GetOption {
	return client.ComparisonLower()
}

// ComparisonHigher option will make the get operation to search for the record whose
// key is strictly > to the supplied key.
func ComparisonHigher() GetOption {
	return client.ComparisonHigher()
}

// ReadOption is an option of the operations that read records: Get and RangeScan.
type ReadOption = client.ReadOption

// IncludeValue includes or excludes the values of the records that Get and RangeScan return. Without
// the values, they return the keys and the versions. Older servers send the values of a RangeScan
// anyway, and the client drops them.
func IncludeValue(include bool) ReadOption {
	return client.IncludeValue(include)
}

// PutOption represents an option for the [SyncClient.Put] operation.
type PutOption = client.PutOption

// ExpectedRecordNotExists Marks that the put operation should only be successful
// if the record does not exist yet.
func ExpectedRecordNotExists() PutOption {
	return client.ExpectedRecordNotExists()
}

// Ephemeral marks the record to be created as an ephemeral record.
// Ephemeral records have their lifecycle tied to a particular client instance, and they
// are automatically deleted when the client instance is closed.
// These records are also deleted if the client cannot communicate with the Oxia
// service for some extended amount of time, and the session between the client and
// the service "expires".
// Application can control the session behavior by setting the session timeout
// appropriately with [WithSessionTimeout] option when creating the client instance.
func Ephemeral() PutOption {
	return client.Ephemeral()
}

// SequenceKeysDeltas will request that the final record key to be
// assigned by the server, based on the prefix record key and
// appending one or more sequences.
// The sequence numbers will be atomically added based on the deltas.
// Deltas must be >= 0 and the first one strictly > 0. If the sequence already
// has more numbers than deltas, the missing deltas are 0.
// SequenceKeysDeltas also requires that a [PartitionKey] option is
// provided.
func SequenceKeysDeltas(delta ...uint64) PutOption {
	return client.SequenceKeysDeltas(delta...)
}

// SecondaryIndex lets users specify additional keys to index the record.
// Index names must not contain '/' and can be used in [UseIndex] options.
// Secondary keys are not required to be unique.
// Multiple secondary indexes can be passed on the same record, even
// reusing multiple times the same indexName.
func SecondaryIndex(indexName string, secondaryKey string) PutOption {
	return client.SecondaryIndex(indexName, secondaryKey)
}

// DeleteOption represents an option for the [SyncClient.Delete] operation.
type DeleteOption = client.DeleteOption

// ExpectedVersionId Marks that the operation should only be successful
// if the versionId of the record stored in the server matches the expected one.
func ExpectedVersionId(versionId int64) DeleteOption {
	return client.ExpectedVersionId(versionId)
}

// DeleteRangeOption represents an option for the [SyncClient.Delete] operation.
type DeleteRangeOption = client.DeleteRangeOption

// ListOption represents an option for the [SyncClient.List] operation.
type ListOption = client.ListOption

// UseIndex selects the secondary index used to interpret keys and key ranges
// in Get, List, and RangeScan operations. Index names must not contain '/'.
// Returned record keys remain the corresponding primary keys.
func UseIndex(indexName string) ListOption {
	return client.UseIndex(indexName)
}

// ShowInternalKeys controls where to list Oxia's own internal keys.
// By default, only user's keys are returned.
func ShowInternalKeys(show bool) ListOption {
	return client.ShowInternalKeys(show)
}

// EndInclusive makes List and RangeScan include the end of the range: the
// record whose key is maxKeyExclusive, or with [UseIndex], the records whose
// secondary key is maxKeyExclusive. An empty maxKeyExclusive is then the empty
// key, rather than no bound. With [UseIndex], a range from a key to the same
// key returns the records whose secondary key is that key.
//
// The leader of a shard includes the end once all the servers of the shard
// support it. Until then, List and RangeScan fail with
// [ErrEndInclusiveUnsupported], rather than leave the end out.
func EndInclusive() ListOption {
	return client.EndInclusive()
}

// RangeScanOption represents an option for the [SyncClient.RangeScan] operation.
type RangeScanOption = client.RangeScanOption

// GetSequenceUpdatesOption represents an option for the [SyncClient.GetSequenceUpdates] operation.
type GetSequenceUpdatesOption = client.GetSequenceUpdatesOption
