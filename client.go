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

// Package oxia provides a Go client library for interacting with Oxia service.
package oxia

import (
	"context"
	"io"

	"github.com/oxia-db/oxia-client-go/internal/client"
)

// NewAsyncClient creates a new Oxia client with the async interface
//
// ServiceAddress is the target host:port of any Oxia server to bootstrap the client. It is used for establishing the
// shard assignments. Ideally this should be a load-balanced endpoint.
//
// A list of ClientOption arguments can be passed to configure the Oxia client.
// Example:
//
//	client, err := oxia.NewAsyncClient("my-oxia-service:6648", oxia.WithBatchLinger(10*time.Milliseconds))
func NewAsyncClient(serviceAddress string, opts ...ClientOption) (AsyncClient, error) {
	options, err := newClientOptions(serviceAddress, opts...)
	if err != nil {
		return nil, err
	}
	c, err := client.NewClient(options)
	if err != nil {
		return nil, err
	}
	return &asyncClient{c}, nil
}

// AsyncClient Oxia client with methods suitable for asynchronous operations.
//
// This interface exposes the same functionality as [SyncClient], though it returns
// a channel instead of an actual result for the performed operations.
//
// This allows to enqueue multiple operations which the client library will be
// able to group and automatically batch.
//
// Batching of requests will ensure a larger throughput and more efficient handling.
// Applications can control the batching by configuring the linger-time with
// [WithBatchLinger] option in [NewAsyncClient].
type AsyncClient interface {
	io.Closer

	// Put Associates a value with a key
	//
	// There are few options that can be passed to the Put operation:
	//  - The Put operation can be made conditional on that the record hasn't changed from
	//    a specific existing version by passing the [ExpectedVersionId] option.
	//  - Client can assert that the record does not exist by passing [ExpectedRecordNotExists]
	//  - Client can create an ephemeral record with [Ephemeral]
	//
	// Returns a [Version] object that contains information about the newly updated record
	// Returns [ErrorUnexpectedVersionId] if the expected version id does not match the
	// current version id of the record
	// Returns [ErrInvalidOptions] if the key is not valid UTF-8
	Put(key string, value []byte, options ...PutOption) <-chan PutResult

	// Delete removes the key and its associated value from the data store.
	//
	// The Delete operation can be made conditional on that the record hasn't changed from
	// a specific existing version by passing the [ExpectedVersionId] option.
	// Returns [ErrorUnexpectedVersionId] if the expected version id does not match the
	// current version id of the record
	// Returns [ErrInvalidOptions] if the key is not valid UTF-8
	Delete(key string, options ...DeleteOption) <-chan error

	// DeleteRange deletes any records with keys within the specified range.
	// Note: Oxia uses a custom sorting order that treats `/` characters in special way.
	// Refer to this documentation for the specifics:
	// https://oxia-db.github.io/docs/features/oxia-key-sorting
	// An empty maxKeyExclusive deletes all the records from minKeyInclusive on.
	// A range that covers both records and Oxia's internal keys fails with
	// [ErrInvalidOptions], and so does a range with a bound that is not valid UTF-8.
	DeleteRange(minKeyInclusive string, maxKeyExclusive string, options ...DeleteRangeOption) <-chan error

	// Get returns the value associated with the specified key.
	// In addition to the value, a version object is also returned, with information
	// about the record state.
	// Returns ErrorKeyNotFound if the record does not exist
	Get(key string, options ...GetOption) <-chan GetResult

	// List any existing keys within the specified range.
	// Note: Oxia uses a custom sorting order that treats `/` characters in special way.
	// Refer to this documentation for the specifics:
	// https://oxia-db.github.io/docs/features/oxia-key-sorting
	// Once ctx is done, the channel is closed, possibly before all the keys and without an error:
	// check ctx.Err() to tell a partial list.
	//
	// Deprecated: use RangeScan with IncludeValue(false), which streams the keys with backpressure and can stop early.
	List(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...ListOption) <-chan ListResult

	// RangeScan perform a scan for existing records with any keys within the specified range.
	// Note: Oxia uses a custom sorting order that treats `/` characters in special way.
	// Refer to this documentation for the specifics:
	// https://oxia-db.github.io/docs/features/oxia-key-sorting
	RangeScan(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...RangeScanOption) <-chan GetResult

	// GetSequenceUpdates allows to subscribe to the updates happening on a sequential key
	// The channel will report the current latest sequence for a given key.
	// Multiple updates can be collapsed into one single event with the
	// highest sequence.
	// The channel is closed once the context is done or the client is closed.
	GetSequenceUpdates(ctx context.Context, prefixKey string, options ...GetSequenceUpdatesOption) (<-chan string, error)

	// GetNotifications creates a new subscription to receive the notifications
	// from Oxia for any change that is applied to the database
	GetNotifications() (Notifications, error)
}

// SyncClient is the main interface to perform operations with Oxia.
//
// Once a client instance is created, it will be valid until it gets explicitly
// closed, and it can be shared across different go-routines.
//
// If any ephemeral records are created (using the [Ephemeral] PutOption), they
// will all be automatically deleted when the client instance is closed, or
// if the process crashed.
type SyncClient interface {
	io.Closer

	// Put Associates a value with a key
	//
	// There are few options that can be passed to the Put operation:
	//  - The Put operation can be made conditional on that the record hasn't changed from
	//    a specific existing version by passing the [ExpectedVersionId] option.
	//  - Client can assert that the record does not exist by passing [ExpectedRecordNotExists]
	//  - Client can create an ephemeral record with [Ephemeral]
	//
	// Returns the actual key of the inserted record
	// Returns a [Version] object that contains information about the newly updated record
	// Returns [ErrorUnexpectedVersionId] if the expected version id does not match the
	// current version id of the record
	// Returns [ErrInvalidOptions] if the key is not valid UTF-8
	Put(ctx context.Context, key string, value []byte, options ...PutOption) (insertedKey string, version Version, err error)

	// Delete removes the key and its associated value from the data store.
	//
	// The Delete operation can be made conditional on that the record hasn't changed from
	// a specific existing version by passing the [ExpectedVersionId] option.
	// Returns [ErrorUnexpectedVersionId] if the expected version id does not match the
	// current version id of the record
	// Returns [ErrInvalidOptions] if the key is not valid UTF-8
	Delete(ctx context.Context, key string, options ...DeleteOption) error

	// DeleteRange deletes any records with keys within the specified range.
	// Note: Oxia uses a custom sorting order that treats `/` characters in special way.
	// Refer to this documentation for the specifics:
	// https://oxia-db.github.io/docs/features/oxia-key-sorting
	// An empty maxKeyExclusive deletes all the records from minKeyInclusive on.
	// A range that covers both records and Oxia's internal keys fails with
	// [ErrInvalidOptions], and so does a range with a bound that is not valid UTF-8.
	DeleteRange(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...DeleteRangeOption) error

	// Get returns the value associated with the specified key.
	// In addition to the value, a version object is also returned, with information
	// about the record state.
	// Returns ErrorKeyNotFound if the record does not exist
	Get(ctx context.Context, key string, options ...GetOption) (storedKey string, value []byte, version Version, err error)

	// List any existing keys within the specified range.
	// Note: Oxia uses a custom sorting order that treats `/` characters in special way.
	// Refer to this documentation for the specifics:
	// https://oxia-db.github.io/docs/features/oxia-key-sorting
	//
	// Deprecated: use RangeScan with IncludeValue(false), which streams the keys with backpressure and can stop early.
	List(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...ListOption) (keys []string, err error)

	// RangeScan perform a scan for existing records with any keys within the specified range.
	// Ordering in results channel is respected only if a [PartitionKey] option is passed (and the keys were
	// inserted with that partition key).
	RangeScan(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...RangeScanOption) <-chan GetResult

	// GetSequenceUpdates allows to subscribe to the updates happening on a sequential key
	// The channel will report the current latest sequence for a given key.
	// Multiple updates can be collapsed into one single event with the
	// highest sequence.
	// The channel is closed once the context is done or the client is closed.
	GetSequenceUpdates(ctx context.Context, prefixKey string, options ...GetSequenceUpdatesOption) (<-chan string, error)

	// GetNotifications creates a new subscription to receive the notifications
	// from Oxia for any change that is applied to the database
	GetNotifications() (Notifications, error)
}

// NewSyncClient creates a new Oxia client with the sync interface
//
// ServiceAddress is the target host:port of any Oxia server to bootstrap the client. It is used for establishing the
// shard assignments. Ideally this should be a load-balanced endpoint.
//
// A list of ClientOption arguments can be passed to configure the Oxia client.
// Example:
//
//	client, err := oxia.NewSyncClient("my-oxia-service:6648", oxia.WithRequestTimeout(30*time.Second))
func NewSyncClient(serviceAddress string, opts ...ClientOption) (SyncClient, error) {
	asyncClient, err := NewAsyncClient(serviceAddress, append([]ClientOption{WithBatchLinger(0)}, opts...)...)
	if err != nil {
		return nil, err
	}
	return newSyncClient(asyncClient), nil
}
