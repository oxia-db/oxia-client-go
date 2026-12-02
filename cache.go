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

	"github.com/pkg/errors"

	"github.com/oxia-db/oxia-client-go/internal/cache"
)

// Cache provides a view of the data stored in Oxia that is locally cached.
//
// The cached values are automatically updated when there are updates or
// deletions.
// The cache is storing de-serialized object.
type Cache[Value any] interface {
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
	Put(ctx context.Context, key string, value Value, options ...PutOption) (string, Version, error)

	// ReadModifyUpdate applies atomically the result of the `modifyFunc` argument into
	// the database.
	// The `modifyFunc` will be pass the current value and will return the modified value
	ReadModifyUpdate(ctx context.Context, key string, modifyFunc ModifyFunc[Value]) error

	// Delete removes the key and its associated value from the data store.
	//
	// The Delete operation can be made conditional on that the record hasn't changed from
	// a specific existing version by passing the [ExpectedVersionId] option.
	// Returns [ErrorUnexpectedVersionId] if the expected version id does not match the
	// current version id of the record
	Delete(ctx context.Context, key string, options ...DeleteOption) error

	// Get returns the value associated with the specified key.
	// In addition to the value, a version object is also returned, with information
	// about the record state.
	// Returns ErrorKeyNotFound if the record does not exist
	Get(ctx context.Context, key string) (Value, Version, error)
}

// ModifyFunc is the transformation function to apply on ReadModifyUpdate.
type ModifyFunc[Value any] func(v Optional[Value]) (Value, error)

// SerializeFunc is the serialization function. eg: [json.Marshall].
type SerializeFunc func(value any) ([]byte, error)

// DeserializeFunc is the deserialization function. eg: [json.Unmarshall].
type DeserializeFunc func(data []byte, value any) error

// Optional represents a wrapper for some value that can be present or not.
type Optional[T any] interface {
	// Present is true if the optional value is set
	Present() bool

	// Empty is true if the optional value is not set
	Empty() bool

	// Get the value and test if it was present
	Get() (value T, ok bool)

	// MustGet get the value and panic if it's not present
	MustGet() T
}

// NewCache creates a new cache object for a specific type
// Uses the `serializeFunc` and `deserializeFunc` for SerDe.
func NewCache[T any](syncClient SyncClient, serializeFunc SerializeFunc, deserializeFunc DeserializeFunc) (Cache[T], error) {
	c, ok := syncClient.(*syncClientImpl)
	if !ok {
		return nil, errors.New("Invalid client implementation")
	}

	cm, err := c.getCacheManager()
	if err != nil {
		return nil, err
	}

	return cache.New(cm, newCacheStore(c), serializeFunc, deserializeFunc,
		func(values *cache.Cache[T, Version]) Cache[T] { return &cacheImpl[T]{c, values} })
}

func newCacheStore(client SyncClient) cache.Store[Version] {
	return cache.Store[Version]{
		Get: func(ctx context.Context, key string) ([]byte, Version, error) {
			_, data, version, err := client.Get(ctx, key)
			return data, version, err
		},
		Update: func(ctx context.Context, key string, data []byte, existing *Version) error {
			versionId := VersionIdNotExists
			if existing != nil {
				versionId = existing.VersionId
			}
			_, _, err := client.Put(ctx, key, data, ExpectedVersionId(versionId))
			return err
		},
		ErrKeyNotFound:         ErrKeyNotFound,
		ErrUnexpectedVersionId: ErrUnexpectedVersionId,
	}
}

func toCacheEvent(n *Notification) cache.Event {
	return cache.Event{
		Type:      n.Type,
		Key:       n.Key,
		VersionId: n.VersionId,
		All:       n.Type == KeyRangeRangeDeleted || n.Type == NotificationsMissed,
	}
}

type cacheImpl[Value any] struct {
	client SyncClient
	values *cache.Cache[Value, Version]
}

func (c *cacheImpl[Value]) Put(ctx context.Context, key string, value Value, options ...PutOption) (
	insertedKey string, version Version, err error) {
	err = c.values.Put(key, value, func(data []byte) (err error) {
		insertedKey, version, err = c.client.Put(ctx, key, data, options...)
		return err
	})
	return insertedKey, version, err
}

func (c *cacheImpl[Value]) Delete(ctx context.Context, key string, options ...DeleteOption) error {
	return c.values.Delete(key, func() error { return c.client.Delete(ctx, key, options...) })
}

func (c *cacheImpl[Value]) Get(ctx context.Context, key string) (Value, Version, error) {
	return c.values.Get(ctx, key)
}

func (c *cacheImpl[Value]) ReadModifyUpdate(ctx context.Context, key string, modifyFunc ModifyFunc[Value]) error {
	return c.values.ReadModifyUpdate(ctx, key,
		func(v *cache.Optional[Value]) (Value, error) { return modifyFunc(v) })
}

func (c *cacheImpl[Value]) Close() error {
	return c.values.Close()
}
