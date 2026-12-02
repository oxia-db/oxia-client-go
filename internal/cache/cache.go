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

// Package cache implements the cache of the records. It doesn't know the types
// of the root package, which pass it the operations of the client.
package cache

import (
	"context"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/dgraph-io/ristretto"
	"github.com/pkg/errors"

	"github.com/oxia-db/oxia-client-go/internal/common/failpoint"
)

const (
	defaultCacheTTL = 5 * time.Minute
)

// API has the operations, the options and the errors of the root package that a
// cache uses.
type API[Value, Version, PutOption, DeleteOption, OptionalValue any] struct {
	Put    func(ctx context.Context, key string, value []byte, options ...PutOption) (string, Version, error)
	Delete func(ctx context.Context, key string, options ...DeleteOption) error
	Get    func(ctx context.Context, key string) ([]byte, Version, error)
	// ExpectedVersion is the option of a Put of the record with the existing
	// version, or of a record that doesn't exist when existing is nil
	ExpectedVersion func(existing *Version) PutOption
	ToOptional      func(v *Optional[Value]) OptionalValue

	ErrKeyNotFound         error
	ErrUnexpectedVersionId error
}

// Cache implements the Cache of the root package, whose types are its parameters.
type Cache[Value, Version, PutOption, DeleteOption, OptionalValue any,
	ModifyFunc ~func(OptionalValue) (Value, error)] struct {
	sync.RWMutex

	api             API[Value, Version, PutOption, DeleteOption, OptionalValue]
	serializeFunc   func(value any) ([]byte, error)
	deserializeFunc func(data []byte, value any) error
	valueCache      *ristretto.Cache

	// The keys that Get is loading from the server, with their evictions: a key
	// evicted while it loads can have changed after the server read the record,
	// and the load must not cache that record then.
	loadsMutex sync.Mutex
	loads      map[string]*keyLoads
}

// The loads of a key in flight, and the evictions of the key since the first one
// started.
type keyLoads struct {
	count     int
	evictions uint64
}

// New creates a cache that the manager evicts from, and returns it wrapped.
func New[Value, Version, PutOption, DeleteOption, OptionalValue any,
	ModifyFunc ~func(OptionalValue) (Value, error), Wrapped any](
	m *Manager, api API[Value, Version, PutOption, DeleteOption, OptionalValue],
	serializeFunc func(value any) ([]byte, error), deserializeFunc func(data []byte, value any) error,
	wrap func(*Cache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc]) Wrapped) (wrapped Wrapped, err error) {
	m.Lock()
	defer m.Unlock()

	c, err := newCache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc](api, m.failpoints, serializeFunc, deserializeFunc)
	if err != nil {
		return wrapped, err
	}
	m.caches = append(m.caches, c)
	return wrap(c), nil
}

func newCache[Value, Version, PutOption, DeleteOption, OptionalValue any,
	ModifyFunc ~func(OptionalValue) (Value, error)](
	api API[Value, Version, PutOption, DeleteOption, OptionalValue], failpoints *failpoint.Failpoints,
	serializeFunc func(value any) ([]byte, error), deserializeFunc func(data []byte, value any) error) (
	*Cache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc], error) {
	c := &Cache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc]{
		api:             api,
		serializeFunc:   serializeFunc,
		deserializeFunc: deserializeFunc,
		loads:           map[string]*keyLoads{},
	}

	var err error
	c.valueCache, err = ristretto.NewCache(&ristretto.Config{
		NumCounters: 1_000_000,
		MaxCost:     64 * 1024 * 1024,
		BufferItems: 64,
	})
	if err = failpoints.Fail("newCache.valueCache", err); err != nil {
		c.valueCache.Close()
		return nil, err
	}
	return c, nil
}

func (c *Cache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc]) handleEvent(e Event) {
	c.RLock()
	defer c.RUnlock()

	if e.All {
		// Ristretto can't list the cached keys between the bounds of the range,
		// so drop all the cached records. Missed notifications can be of any
		// record.
		c.evictAll()
		return
	}
	c.evict(e.Key)
}

// The eviction and the Set of a load that raced it are ordered by the loads
// mutex: either the load sees the eviction and skips its Set, or the Set is
// applied before the eviction, which removes it.
func (c *Cache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc]) evict(key string) {
	c.loadsMutex.Lock()
	defer c.loadsMutex.Unlock()

	if kl, ok := c.loads[key]; ok {
		kl.evictions++
	}
	c.valueCache.Del(key)
}

func (c *Cache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc]) evictAll() {
	c.loadsMutex.Lock()
	defer c.loadsMutex.Unlock()

	for _, kl := range c.loads {
		kl.evictions++
	}
	c.valueCache.Clear()
}

func (c *Cache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc]) Put(ctx context.Context, key string, value Value, options ...PutOption) (
	insertedKey string, version Version, err error) {
	data, err := c.serializeFunc(value)
	if err != nil {
		return "", version, errors.Wrap(err, "failed to serialize value")
	}

	insertedKey, version, err = c.api.Put(ctx, key, data, options...)
	if !errors.Is(err, c.api.ErrUnexpectedVersionId) {
		c.evict(key)
	}
	return insertedKey, version, err
}

func (c *Cache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc]) Delete(ctx context.Context, key string, options ...DeleteOption) error {
	err := c.api.Delete(ctx, key, options...)
	c.evict(key)
	return err
}

func (c *Cache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc]) Get(ctx context.Context, key string) (value Value, version Version, err error) {
	if cachedValue, cached := c.valueCache.Get(key); cached {
		if cv, present := cachedValue.(*Optional[valueVersion[Value, Version]]).Get(); present {
			return cv.value, cv.version, nil
		}

		return value, version, c.api.ErrKeyNotFound
	}

	return c.load(ctx, key)
}

func (c *Cache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc]) load(ctx context.Context, key string) (value Value, version Version, err error) {
	kl, evictions := c.startLoad(key)
	defer c.endLoad(key, kl)

	// Cache the record only if the key was not evicted since the load started,
	// as the eviction can be of a change applied after the server read it
	set := func(cr *Optional[valueVersion[Value, Version]], cost int64, ttl time.Duration) {
		// Close waits for the Set: Wait would block forever on a cache that
		// stopped applying its buffer
		c.RLock()
		defer c.RUnlock()
		c.loadsMutex.Lock()
		defer c.loadsMutex.Unlock()

		if kl.evictions == evictions {
			c.valueCache.SetWithTTL(key, cr, cost, ttl)
			// Apply the Set now: an eviction removes the records in the
			// store, not the buffered ones
			c.valueCache.Wait()
		}
	}

	data, existingVersion, err := c.api.Get(ctx, key)
	if errors.Is(err, c.api.ErrKeyNotFound) {
		cr := EmptyOptional[valueVersion[Value, Version]]()
		set(cr, 0, 0)
		return value, version, err
	}

	if err != nil {
		return value, version, err
	}

	if err := c.deserializeFunc(data, &value); err != nil {
		return value, version, errors.Wrap(err, "failed to deserialize value")
	}

	cr := OptionalOf(valueVersion[Value, Version]{
		value:   value,
		version: existingVersion,
	})

	set(cr, int64(len(data)), defaultCacheTTL)
	return value, existingVersion, nil
}

// Registers a load of the key, and returns the evictions of the key so far.
func (c *Cache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc]) startLoad(key string) (*keyLoads, uint64) {
	c.loadsMutex.Lock()
	defer c.loadsMutex.Unlock()

	kl, ok := c.loads[key]
	if !ok {
		kl = &keyLoads{}
		c.loads[key] = kl
	}
	kl.count++
	return kl, kl.evictions
}

func (c *Cache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc]) endLoad(key string, kl *keyLoads) {
	c.loadsMutex.Lock()
	defer c.loadsMutex.Unlock()

	kl.count--
	if kl.count == 0 {
		delete(c.loads, key)
	}
}

func (c *Cache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc]) ReadModifyUpdate(ctx context.Context, key string,
	modifyFunc ModifyFunc) error {
	return backoff.Retry(func() error {
		var optValue *Optional[Value]
		var existing *Version
		existingValue, version, err := c.Get(ctx, key)

		switch {
		case errors.Is(err, c.api.ErrKeyNotFound):
			optValue = EmptyOptional[Value]()
		case err != nil:
			return backoff.Permanent(err)
		default:
			optValue = OptionalOf(existingValue)
			existing = &version
		}

		newValue, err := modifyFunc(c.api.ToOptional(optValue))
		if err != nil {
			return backoff.Permanent(err)
		}

		_, _, err = c.Put(ctx, key, newValue, c.api.ExpectedVersion(existing))
		if err != nil {
			if errors.Is(err, c.api.ErrUnexpectedVersionId) {
				// Retry on conflict
				return err
			}

			return backoff.Permanent(err)
		}

		return nil
	}, backoff.WithContext(backoff.NewExponentialBackOff(), ctx))
}

func (c *Cache[Value, Version, PutOption, DeleteOption, OptionalValue, ModifyFunc]) Close() error {
	c.Lock()
	defer c.Unlock()

	c.valueCache.Close()
	return nil
}

type valueVersion[Value any, Version any] struct {
	value   Value
	version Version
}
