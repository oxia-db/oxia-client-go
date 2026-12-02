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
	"io"

	"github.com/oxia-db/oxia-client-go/internal/client"
)

// Cache reads records through a local cache of their deserialized values.
//
// The notifications of the namespace remove the records that changed from the
// cache, shortly after the changes: a Get can return an old value until then.
// The values stay in the cache for at most 5 minutes. A Get also caches that a
// record doesn't exist.
//
// A cached value is shared by all the calls that return it: don't modify it, for
// example when Value is a pointer or a map.
//
// The cache looks records up by their key only: it doesn't find the records
// that were written with a [PartitionKey].
//
// A Cache can be shared across goroutines.
type Cache[Value any] interface {
	// Closer closes the cache, and leaves the [SyncClient] open. Closing the
	// client also closes the cache.
	io.Closer

	// Put serializes the value and associates it with the key, as
	// [SyncClient.Put] does with the same options. It returns the key and the
	// version of the record.
	//
	// The key is removed from the cache, and not updated: the next Get loads it.
	Put(ctx context.Context, key string, value Value, options ...PutOption) (string, Version, error)

	// ReadModifyUpdate replaces the value of the record with the result of
	// modifyFunc, atomically. modifyFunc receives the current value, or an empty
	// [Optional] if the record doesn't exist, which is then created.
	//
	// When another writer changes the record in the meantime, modifyFunc is
	// called again, after a delay, with the value read again: it can be called
	// many times, and must not have side effects. An error of modifyFunc is
	// returned without a write.
	ReadModifyUpdate(ctx context.Context, key string, modifyFunc ModifyFunc[Value]) error

	// Delete deletes the record and removes it from the cache, as
	// [SyncClient.Delete] does with the same options.
	Delete(ctx context.Context, key string, options ...DeleteOption) error

	// Get returns the value of the record and its version, from the cache or,
	// if it isn't there, from the server.
	//
	// It fails with [ErrKeyNotFound] if the record doesn't exist.
	Get(ctx context.Context, key string) (Value, Version, error)
}

// NewCache creates a [Cache] of the values of type T, which are converted to
// and from bytes with serializeFunc and deserializeFunc:
//
//	cache, err := oxia.NewCache[Config](client, json.Marshal, json.Unmarshal)
//
// The client must come from [NewSyncClient]. The namespace must have its
// notifications enabled. The caches of a client share one subscription to them,
// which the first NewCache waits for.
func NewCache[T any](syncClient SyncClient, serializeFunc SerializeFunc, deserializeFunc DeserializeFunc) (Cache[T], error) {
	return client.NewCache[T](syncClient, serializeFunc, deserializeFunc)
}
