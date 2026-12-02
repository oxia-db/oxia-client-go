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

// Package oxia is the Go client of Oxia, a distributed metadata store and
// coordination system.
//
// A [SyncClient] reads and writes the records of a namespace, and an
// [AsyncClient] does the same without waiting for the results. A [Cache] keeps
// deserialized records in memory, and an [AdminClient] manages the cluster.
//
//	client, err := oxia.NewSyncClient("localhost:6648")
//	if err != nil {
//		return err
//	}
//	defer client.Close()
//
//	_, version, err := client.Put(ctx, "/my-key", []byte("value"))
//	if err != nil {
//		return err
//	}
//	_, _, err = client.Put(ctx, "/my-key", []byte("value-2"), oxia.ExpectedVersionId(version.VersionId))
//	if errors.Is(err, oxia.ErrUnexpectedVersionId) {
//		// Another client changed the record
//	}
//
// The requests that fail because of a temporary condition, such as the election
// of the leader of a shard, are retried until the request timeout.
package oxia

import (
	"context"
	"io"

	"github.com/oxia-db/oxia-client-go/internal/client"
)

// NewAsyncClient creates an [AsyncClient].
//
// serviceAddress is the host:port of any Oxia server, or preferably of a load
// balancer in front of them. The client gets the addresses of the other servers
// from it. With the prefix "tls://", the connection uses TLS with the default
// configuration; see [WithTLS] for another one.
//
// It waits for the shards of the namespace, for at most the timeout of
// [WithRequestTimeout], and fails if it can't get them. It also fails if an
// option is not valid, with an error that matches the errors of all these
// options.
//
// The options configure the client:
//
//	client, err := oxia.NewAsyncClient("my-oxia-service:6648", oxia.WithBatchLinger(10*time.Millisecond))
func NewAsyncClient(serviceAddress string, opts ...ClientOption) (AsyncClient, error) {
	return client.NewAsyncClient(serviceAddress, opts...)
}

// AsyncClient reads and writes the records of a namespace without waiting for
// the results: its methods return channels that receive them.
//
// The client groups the pending operations in batches, one per shard, which
// gives a higher throughput than a [SyncClient] when many operations are in
// flight. [WithBatchLinger] and [WithMaxRequestsPerBatch] configure the batches.
//
// The channels that Put, Delete, DeleteRange and Get return receive one result
// and are closed. They don't need to be read. These methods can block while too
// many operations are pending. The operations that are still pending when the
// client is closed can fail with [ErrShuttingDown].
//
// A client can be shared across goroutines, and is valid until it is closed.
type AsyncClient interface {
	// Closer closes the client: it ends its sessions, which deletes its
	// [Ephemeral] records, its subscriptions and its connections.
	io.Closer

	// Put associates the value with the key: it creates the record, or replaces
	// the existing one.
	//
	// The options can change that:
	//  - [ExpectedVersionId] only replaces a given version of the record.
	//  - [ExpectedRecordNotExists] only creates the record.
	//  - [Ephemeral] ties the record to the lifetime of the client.
	//  - [PartitionKey] selects the shard of the record.
	//  - [SequenceKeysDeltas] makes the server generate the key.
	//  - [SecondaryIndex] indexes the record by other keys.
	//
	// The result has the key of the record, which differs from the key argument
	// only with [SequenceKeysDeltas], and the new version of the record.
	//
	// It fails with [ErrUnexpectedVersionId] if the condition on the version
	// isn't met, and with [ErrInvalidOptions] if the options are not valid
	// together or the key is not valid UTF-8.
	//
	// The first [Ephemeral] Put on a shard blocks until the session of the client
	// with that shard is established.
	Put(key string, value []byte, options ...PutOption) <-chan PutResult

	// Delete deletes the record with the given key. [ExpectedVersionId] only
	// deletes a given version of the record, and [PartitionKey] must be the one
	// the record was written with, if any.
	//
	// It fails with [ErrKeyNotFound] if the record doesn't exist, with
	// [ErrUnexpectedVersionId] if the condition on the version isn't met, and
	// with [ErrInvalidOptions] if the key is not valid UTF-8.
	Delete(key string, options ...DeleteOption) <-chan error

	// DeleteRange deletes the records whose keys are in the range, from
	// minKeyInclusive to maxKeyExclusive. An empty maxKeyExclusive deletes all
	// the records from minKeyInclusive on. The keys are compared with the
	// [key sorting] of the namespace.
	//
	// The range is deleted from all the shards, or with [PartitionKey], only from
	// the shard of that key. It is atomic on each shard, and not across the
	// shards: when it fails, some of them may have deleted their records.
	//
	// It fails with [ErrInvalidOptions] if a bound is not valid UTF-8, or if the
	// range covers both records and the internal keys of Oxia.
	//
	// [key sorting]: https://oxia-db.github.io/docs/features/oxia-key-sorting
	DeleteRange(minKeyInclusive string, maxKeyExclusive string, options ...DeleteRangeOption) <-chan error

	// Get returns the record with the given key: the result has its key, its
	// value and its version.
	//
	// The options can change which record that is:
	//  - [ComparisonFloor], [ComparisonCeiling], [ComparisonLower] and
	//    [ComparisonHigher] get the record with the closest key.
	//  - [UseIndex] looks the key up in a secondary index.
	//  - [PartitionKey] must be the one the record was written with, if any.
	//  - [IncludeValue] can leave the value out.
	//
	// Without a [PartitionKey], the closest key and the secondary indexes are
	// looked up on all the shards.
	//
	// It fails with [ErrKeyNotFound] if there is no such record.
	Get(key string, options ...GetOption) <-chan GetResult

	// List returns the keys in the range, from minKeyInclusive to
	// maxKeyExclusive. An empty maxKeyExclusive lists all the keys from
	// minKeyInclusive on. The keys are compared with the [key sorting] of the
	// namespace.
	//
	// The options are [UseIndex], [EndInclusive], [ShowInternalKeys] and
	// [PartitionKey]. Without a [PartitionKey], the keys come from all the shards
	// and are only ordered within each shard.
	//
	// The channel can have many results, and is closed at the end. A shard that
	// fails sends a result with an error, while the other shards continue. Once
	// ctx is done, the channel is closed, possibly before all the keys and
	// without an error: check ctx.Err() to tell a partial list.
	//
	// Read the channel until it is closed, or cancel ctx to stop early.
	//
	// Deprecated: use RangeScan with IncludeValue(false), which streams the keys with backpressure and can stop early.
	//
	// [key sorting]: https://oxia-db.github.io/docs/features/oxia-key-sorting
	List(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...ListOption) <-chan ListResult

	// RangeScan streams the records whose keys are in the range, from
	// minKeyInclusive to maxKeyExclusive. An empty maxKeyExclusive scans all the
	// records from minKeyInclusive on. The keys are compared with the
	// [key sorting] of the namespace.
	//
	// The options are [UseIndex], [EndInclusive], [ShowInternalKeys],
	// [IncludeValue] and [PartitionKey]. Without a [PartitionKey], all the shards
	// are scanned.
	//
	// The records are sent in the order of their keys, across all the shards.
	// With [UseIndex], they are in the order of their secondary keys, except that
	// older servers only let the client order them within each shard.
	//
	// The channel is closed at the end. When the scan fails, the last result has
	// the error. The scan of each shard must complete within the timeout of
	// [WithRequestTimeout], including the time that the caller takes to read.
	//
	// To stop early, cancel ctx: the channel is then closed, after a last result
	// with the error of ctx. Without that, the goroutines of the scan wait for
	// their results to be read.
	//
	// [key sorting]: https://oxia-db.github.io/docs/features/oxia-key-sorting
	RangeScan(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...RangeScanOption) <-chan GetResult

	// GetSequenceUpdates subscribes to the keys that the server generates for
	// prefixKey, with [SequenceKeysDeltas]. The channel receives the latest key
	// of the sequence, if there is one, and then the latest key after each
	// change. Several changes can be reported as one, with the highest key.
	//
	// The [PartitionKey] of the sequence is required: it fails with
	// [ErrInvalidOptions] without it. The subscription is retried when it is
	// interrupted.
	//
	// The channel is closed once ctx is done or the client is closed.
	GetSequenceUpdates(ctx context.Context, prefixKey string, options ...GetSequenceUpdatesOption) (<-chan string, error)

	// GetNotifications subscribes to the changes of all the records of the
	// namespace, from now on. It waits until the subscription is established on
	// all the shards, for at most the timeout of [WithRequestTimeout].
	//
	// The notifications must be enabled on the namespace: it fails with
	// [ErrNotificationsNotEnabled] otherwise.
	//
	// Close the returned [Notifications] to end the subscription. Closing the
	// client also ends it.
	GetNotifications() (Notifications, error)
}

// SyncClient reads and writes the records of a namespace, and waits for the
// results.
//
// A client can be shared across goroutines, and is valid until it is closed.
//
// When the context of a Put, Delete or DeleteRange is done before the result,
// the method returns the error of the context. A write that was already sent by
// then may still be applied, and one that wasn't is dropped.
//
// A write that fails for another reason, such as a timeout, may also have been
// applied, unless the error is the status of the write, such as
// [ErrUnexpectedVersionId].
type SyncClient interface {
	// Closer closes the client: it ends its sessions, which deletes its
	// [Ephemeral] records, its subscriptions, its caches and its connections.
	io.Closer

	// Put associates the value with the key: it creates the record, or replaces
	// the existing one.
	//
	// The options can change that:
	//  - [ExpectedVersionId] only replaces a given version of the record.
	//  - [ExpectedRecordNotExists] only creates the record.
	//  - [Ephemeral] ties the record to the lifetime of the client.
	//  - [PartitionKey] selects the shard of the record.
	//  - [SequenceKeysDeltas] makes the server generate the key.
	//  - [SecondaryIndex] indexes the record by other keys.
	//
	// It returns the key of the record, which differs from the key argument only
	// with [SequenceKeysDeltas], and the new version of the record.
	//
	// It fails with [ErrUnexpectedVersionId] if the condition on the version
	// isn't met, and with [ErrInvalidOptions] if the options are not valid
	// together or the key is not valid UTF-8.
	//
	// The first [Ephemeral] Put on a shard blocks until the session of the client
	// with that shard is established, even if ctx is done.
	Put(ctx context.Context, key string, value []byte, options ...PutOption) (insertedKey string, version Version, err error)

	// Delete deletes the record with the given key. [ExpectedVersionId] only
	// deletes a given version of the record, and [PartitionKey] must be the one
	// the record was written with, if any.
	//
	// It fails with [ErrKeyNotFound] if the record doesn't exist, with
	// [ErrUnexpectedVersionId] if the condition on the version isn't met, and
	// with [ErrInvalidOptions] if the key is not valid UTF-8.
	Delete(ctx context.Context, key string, options ...DeleteOption) error

	// DeleteRange deletes the records whose keys are in the range, from
	// minKeyInclusive to maxKeyExclusive. An empty maxKeyExclusive deletes all
	// the records from minKeyInclusive on. The keys are compared with the
	// [key sorting] of the namespace.
	//
	// The range is deleted from all the shards, or with [PartitionKey], only from
	// the shard of that key. It is atomic on each shard, and not across the
	// shards: when it fails, some of them may have deleted their records.
	//
	// It fails with [ErrInvalidOptions] if a bound is not valid UTF-8, or if the
	// range covers both records and the internal keys of Oxia.
	//
	// [key sorting]: https://oxia-db.github.io/docs/features/oxia-key-sorting
	DeleteRange(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...DeleteRangeOption) error

	// Get returns the record with the given key: its key, its value and its
	// version.
	//
	// The options can change which record that is:
	//  - [ComparisonFloor], [ComparisonCeiling], [ComparisonLower] and
	//    [ComparisonHigher] get the record with the closest key.
	//  - [UseIndex] looks the key up in a secondary index.
	//  - [PartitionKey] must be the one the record was written with, if any.
	//  - [IncludeValue] can leave the value out.
	//
	// Without a [PartitionKey], the closest key and the secondary indexes are
	// looked up on all the shards.
	//
	// It fails with [ErrKeyNotFound] if there is no such record.
	Get(ctx context.Context, key string, options ...GetOption) (storedKey string, value []byte, version Version, err error)

	// List returns the keys in the range, from minKeyInclusive to
	// maxKeyExclusive. An empty maxKeyExclusive lists all the keys from
	// minKeyInclusive on. The keys are compared with the [key sorting] of the
	// namespace.
	//
	// The options are [UseIndex], [EndInclusive], [ShowInternalKeys] and
	// [PartitionKey]. Without a [PartitionKey], the keys come from all the shards
	// and are only ordered within each shard.
	//
	// All the keys are held in memory. It returns no keys when it fails.
	//
	// Deprecated: use RangeScan with IncludeValue(false), which streams the keys with backpressure and can stop early.
	//
	// [key sorting]: https://oxia-db.github.io/docs/features/oxia-key-sorting
	List(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...ListOption) (keys []string, err error)

	// RangeScan streams the records whose keys are in the range, from
	// minKeyInclusive to maxKeyExclusive. An empty maxKeyExclusive scans all the
	// records from minKeyInclusive on. The keys are compared with the
	// [key sorting] of the namespace.
	//
	// The options are [UseIndex], [EndInclusive], [ShowInternalKeys],
	// [IncludeValue] and [PartitionKey]. Without a [PartitionKey], all the shards
	// are scanned.
	//
	// The records are sent in the order of their keys, across all the shards.
	// With [UseIndex], they are in the order of their secondary keys, except that
	// older servers only let the client order them within each shard.
	//
	// The channel is closed at the end. When the scan fails, the last result has
	// the error. The scan of each shard must complete within the timeout of
	// [WithRequestTimeout], including the time that the caller takes to read.
	//
	// To stop early, cancel ctx: the channel is then closed, after a last result
	// with the error of ctx. Without that, the goroutines of the scan wait for
	// their results to be read.
	//
	// [key sorting]: https://oxia-db.github.io/docs/features/oxia-key-sorting
	RangeScan(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...RangeScanOption) <-chan GetResult

	// GetSequenceUpdates subscribes to the keys that the server generates for
	// prefixKey, with [SequenceKeysDeltas]. The channel receives the latest key
	// of the sequence, if there is one, and then the latest key after each
	// change. Several changes can be reported as one, with the highest key.
	//
	// The [PartitionKey] of the sequence is required: it fails with
	// [ErrInvalidOptions] without it. The subscription is retried when it is
	// interrupted.
	//
	// The channel is closed once ctx is done or the client is closed.
	GetSequenceUpdates(ctx context.Context, prefixKey string, options ...GetSequenceUpdatesOption) (<-chan string, error)

	// GetNotifications subscribes to the changes of all the records of the
	// namespace, from now on. It waits until the subscription is established on
	// all the shards, for at most the timeout of [WithRequestTimeout].
	//
	// The notifications must be enabled on the namespace: it fails with
	// [ErrNotificationsNotEnabled] otherwise.
	//
	// Close the returned [Notifications] to end the subscription. Closing the
	// client also ends it.
	GetNotifications() (Notifications, error)
}

// NewSyncClient creates a [SyncClient].
//
// It takes the arguments of [NewAsyncClient], and fails in the same cases. The
// only difference is that the batch linger is zero by default, as the callers
// wait for the results:
//
//	client, err := oxia.NewSyncClient("my-oxia-service:6648", oxia.WithRequestTimeout(10*time.Second))
func NewSyncClient(serviceAddress string, opts ...ClientOption) (SyncClient, error) {
	return client.NewSyncClient(serviceAddress, opts...)
}
