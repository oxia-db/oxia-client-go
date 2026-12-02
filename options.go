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

// BaseOption is an option of all the operations. It can be passed to each of them.
type BaseOption = client.BaseOption

// PartitionKey selects the shard of the operation with partitionKey, instead of
// the key of the record. The records with the same partition key are always in
// the same shard.
//
// A record that is written with a partition key must be read, modified and
// deleted with the same one. An empty partition key is valid.
//
// The operations on a range, and the ones that look up the closest key or a
// secondary index, only use the shard of the partition key, instead of all the
// shards. [SequenceKeysDeltas] and GetSequenceUpdates require a partition key.
func PartitionKey(partitionKey string) BaseOption {
	return client.PartitionKey(partitionKey)
}

// ClientOption is an option of [NewAsyncClient] and [NewSyncClient]. When an
// option is passed several times, the last one wins.
type ClientOption = client.ClientOption

// WithNamespace sets the namespace of the client. The default is
// [DefaultNamespace]. It must not be empty.
func WithNamespace(namespace string) ClientOption {
	return client.WithNamespace(namespace)
}

// WithBatchLinger sets how long a batch waits for more requests before it is
// sent. The default is [DefaultBatchLinger] for an [AsyncClient], and zero for a
// [SyncClient].
//
// It must not be negative. Zero sends each request without waiting, which
// disables batching.
func WithBatchLinger(batchLinger time.Duration) ClientOption {
	return client.WithBatchLinger(batchLinger)
}

// WithMaxRequestsPerBatch sets the number of requests at which a batch is sent
// without waiting any longer. The default is [DefaultMaxRequestsPerBatch].
//
// It must be positive. One disables batching.
func WithMaxRequestsPerBatch(maxRequestsPerBatch int) ClientOption {
	return client.WithMaxRequestsPerBatch(maxRequestsPerBatch)
}

// WithRequestTimeout sets how long a request can take, including its retries,
// before it fails. The default is [DefaultRequestTimeout]. It must be positive.
//
// It is also how long the creation of the client waits for the shards, and how
// long the scan of a shard can take in List and RangeScan.
func WithRequestTimeout(requestTimeout time.Duration) ClientOption {
	return client.WithRequestTimeout(requestTimeout)
}

// WithMeterProvider sets the OpenTelemetry provider of the metrics of the
// operations. By default, and when it is nil, they are not recorded.
//
// The metrics of the gRPC calls always use the global provider.
func WithMeterProvider(meterProvider metric.MeterProvider) ClientOption {
	return client.WithMeterProvider(meterProvider)
}

// WithGlobalMeterProvider is [WithMeterProvider] with the global OpenTelemetry
// provider, as it is when this function is called.
func WithGlobalMeterProvider() ClientOption {
	return client.WithGlobalMeterProvider()
}

// WithSessionTimeout sets how long the servers keep the session of the client,
// with its [Ephemeral] records, when they don't hear from it. The default is
// [DefaultSessionTimeout].
//
// It must be positive, and the servers only accept a timeout from 2 seconds to 5
// minutes. A shorter timeout deletes the records of a lost client sooner, and a
// longer one tolerates longer interruptions.
func WithSessionTimeout(sessionTimeout time.Duration) ClientOption {
	return client.WithSessionTimeout(sessionTimeout)
}

// WithIdentity sets the identity of the client, which is stored in the
// [Version] of its [Ephemeral] records. The default is a random UUID. It must not
// be empty.
func WithIdentity(identity string) ClientOption {
	return client.WithIdentity(identity)
}

// WithTLS makes all the connections use TLS with the given configuration, which
// must not be nil. By default, only the connections to the addresses that start
// with "tls://" use TLS.
func WithTLS(tlsConf *tls.Config) ClientOption {
	return client.WithTLS(tlsConf)
}

// WithAuthentication sets the credentials that are sent with each request. By
// default, there are none. It must not be nil. See the auth package.
func WithAuthentication(authentication auth.Authentication) ClientOption {
	return client.WithAuthentication(authentication)
}

// WithFailureInjection makes the client misbehave in the given ways. It is for
// tests only.
func WithFailureInjection(failures []Failure) ClientOption {
	return client.WithFailureInjection(failures)
}

// WithSessionKeepAliveTicker sets how often the client tells the servers that
// its session is alive. It is experimental, and for tests only.
//
// The default is a tenth of the session timeout. A shorter interval is ignored,
// and the interval is at least 2 seconds.
func WithSessionKeepAliveTicker(ticker time.Duration) ClientOption {
	return client.WithSessionKeepAliveTicker(ticker)
}

// GetOption is an option of [SyncClient.Get] and [AsyncClient.Get].
type GetOption = client.GetOption

// ComparisonEqual makes Get return the record whose key is the given key. It is
// the default.
func ComparisonEqual() GetOption {
	return client.ComparisonEqual()
}

// ComparisonFloor makes Get return the record with the highest key that is lower
// than or equal to the given key.
func ComparisonFloor() GetOption {
	return client.ComparisonFloor()
}

// ComparisonCeiling makes Get return the record with the lowest key that is
// higher than or equal to the given key.
func ComparisonCeiling() GetOption {
	return client.ComparisonCeiling()
}

// ComparisonLower makes Get return the record with the highest key that is
// strictly lower than the given key.
func ComparisonLower() GetOption {
	return client.ComparisonLower()
}

// ComparisonHigher makes Get return the record with the lowest key that is
// strictly higher than the given key.
func ComparisonHigher() GetOption {
	return client.ComparisonHigher()
}

// ReadOption is an option of the operations that read records: Get and
// RangeScan. It can be passed to both.
type ReadOption = client.ReadOption

// IncludeValue tells whether Get and RangeScan return the values of the records,
// which is the default, or only their keys and versions.
//
// Older servers send the values of a RangeScan anyway, and the client drops
// them.
func IncludeValue(include bool) ReadOption {
	return client.IncludeValue(include)
}

// PutOption is an option of [SyncClient.Put], [AsyncClient.Put] and
// [Cache.Put].
type PutOption = client.PutOption

// ExpectedRecordNotExists makes a Put succeed only if the record doesn't exist.
// Otherwise, it fails with [ErrUnexpectedVersionId].
func ExpectedRecordNotExists() PutOption {
	return client.ExpectedRecordNotExists()
}

// Ephemeral ties the record to the client that puts it: it is deleted
// automatically when the client is closed, or when its session expires because
// the servers didn't hear from it for the timeout of [WithSessionTimeout].
//
// A later Put of the record without this option makes it a regular record.
func Ephemeral() PutOption {
	return client.Ephemeral()
}

// SequenceKeysDeltas makes the server generate the key of the record. The key of
// the Put is a prefix, to which the server appends one number of 20 digits per
// delta:
//
//	// The key is "/jobs-00000000000000000001", then "/jobs-00000000000000000002"
//	key, _, err := client.Put(ctx, "/jobs", value, oxia.PartitionKey("jobs"), oxia.SequenceKeysDeltas(1))
//
// Each number is the one of the last key of the sequence plus its delta, and the
// update is atomic. The first delta must be positive, and the others can be
// zero. If the last key has more numbers than there are deltas, the missing
// deltas are zero.
//
// It requires a [PartitionKey], which must be the same for the whole sequence,
// and can't be used with [ExpectedVersionId] or [ExpectedRecordNotExists]: the
// Put fails with [ErrInvalidOptions]. See GetSequenceUpdates to follow a
// sequence.
func SequenceKeysDeltas(delta ...uint64) PutOption {
	return client.SequenceKeysDeltas(delta...)
}

// SecondaryIndex adds the record to the index indexName, with the key
// secondaryKey. [UseIndex] then finds the record by that key.
//
// The name of the index must not contain '/': the Put fails with
// [ErrInvalidOptions] otherwise. The secondary keys don't have to be unique. The
// option can be passed several times, also with the same index, to index the
// record by several keys.
//
// A Put replaces all the index keys of the record: pass them with each Put.
func SecondaryIndex(indexName string, secondaryKey string) PutOption {
	return client.SecondaryIndex(indexName, secondaryKey)
}

// DeleteOption is an option of [SyncClient.Delete], [AsyncClient.Delete] and
// [Cache.Delete]. It can also be passed to Put.
type DeleteOption = client.DeleteOption

// ExpectedVersionId makes a Put or a Delete succeed only if the version of the
// record is versionId, from [Version]. Otherwise, it fails with
// [ErrUnexpectedVersionId].
func ExpectedVersionId(versionId int64) DeleteOption {
	return client.ExpectedVersionId(versionId)
}

// DeleteRangeOption is an option of [SyncClient.DeleteRange] and
// [AsyncClient.DeleteRange].
type DeleteRangeOption = client.DeleteRangeOption

// ListOption is an option of List. It can also be passed to RangeScan and Get.
type ListOption = client.ListOption

// UseIndex makes Get, List and RangeScan look the keys up in the secondary index
// indexName, instead of the keys of the records. The records are added to the
// index with [SecondaryIndex], and the name must not contain '/'.
//
// The results have the keys of the records, not the secondary keys.
func UseIndex(indexName string) ListOption {
	return client.UseIndex(indexName)
}

// ShowInternalKeys tells whether List and RangeScan also return the internal
// keys of Oxia. By default, they don't. Get ignores it.
func ShowInternalKeys(show bool) ListOption {
	return client.ShowInternalKeys(show)
}

// EndInclusive makes List and RangeScan include the end of the range: the
// record whose key is maxKeyExclusive, or with [UseIndex], the records whose
// secondary key is maxKeyExclusive. An empty maxKeyExclusive is then the empty
// key, rather than no bound. With [UseIndex], a range from a key to the same
// key returns the records whose secondary key is that key. Get ignores it.
//
// The leader of a shard includes the end once all the servers of the shard
// support it. Until then, List and RangeScan fail with
// [ErrEndInclusiveUnsupported], rather than leave the end out.
func EndInclusive() ListOption {
	return client.EndInclusive()
}

// RangeScanOption is an option of [SyncClient.RangeScan] and
// [AsyncClient.RangeScan].
type RangeScanOption = client.RangeScanOption

// GetSequenceUpdatesOption is an option of [SyncClient.GetSequenceUpdates] and
// [AsyncClient.GetSequenceUpdates]. [PartitionKey] is required.
type GetSequenceUpdatesOption = client.GetSequenceUpdatesOption
