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
	"sync"

	"github.com/pkg/errors"
	"go.uber.org/multierr"

	"github.com/oxia-db/oxia-client-go/internal/cache"
	"github.com/oxia-db/oxia-client-go/internal/client"
	"github.com/oxia-db/oxia-client-go/internal/model"
)

type syncClientImpl struct {
	sync.Mutex

	asyncClient  AsyncClient
	cacheManager *cache.Manager
}

func newSyncClient(asyncClient AsyncClient) SyncClient {
	return &syncClientImpl{
		asyncClient:  asyncClient,
		cacheManager: nil,
	}
}

func (c *syncClientImpl) getCacheManager() (*cache.Manager, error) {
	c.Lock()
	defer c.Unlock()

	if c.cacheManager != nil {
		return c.cacheManager, nil
	}

	notifications, err := c.GetNotifications()
	if err != nil {
		return nil, errors.Wrap(err, "failed to create notifications client")
	}
	c.cacheManager = cache.NewManager(notifications, toCacheEvent, nil)
	return c.cacheManager, nil
}

func (c *syncClientImpl) Close() error {
	c.Lock()
	defer c.Unlock()

	var err error
	if c.cacheManager != nil {
		err = c.cacheManager.Close()
	}
	return multierr.Combine(err, c.asyncClient.Close())
}

// callContextOption ties a write to the context of the SyncClient caller: once
// the context is done, the write is dropped unless it was sent already.
type callContextOption struct {
	callContext *model.CallContext
}

func (o *callContextOption) applyPut(opts *client.PutOptions) {
	opts.CallContext = o.callContext
}

func (o *callContextOption) applyDelete(opts *client.DeleteOptions) {
	opts.CallContext = o.callContext
}

func (o *callContextOption) applyDeleteRange(opts *client.DeleteRangeOptions) {
	opts.CallContext = o.callContext
}

func (c *syncClientImpl) Put(ctx context.Context, key string, value []byte, options ...PutOption) (string, Version, error) {
	callContext := model.NewCallContext(ctx)
	options = append([]PutOption{&callContextOption{callContext}}, options...)
	r, ok := client.Await(ctx, c.asyncClient.Put(key, value, options...))
	if !ok {
		return "", Version{}, callContext.Cancel()
	}
	return r.Key, r.Version, r.Err
}

func (c *syncClientImpl) Delete(ctx context.Context, key string, options ...DeleteOption) error {
	callContext := model.NewCallContext(ctx)
	options = append([]DeleteOption{&callContextOption{callContext}}, options...)
	err, ok := client.Await(ctx, c.asyncClient.Delete(key, options...))
	if !ok {
		return callContext.Cancel()
	}
	return err
}

func (c *syncClientImpl) DeleteRange(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...DeleteRangeOption) error {
	callContext := model.NewCallContext(ctx)
	options = append([]DeleteRangeOption{&callContextOption{callContext}}, options...)
	err, ok := client.Await(ctx, c.asyncClient.DeleteRange(minKeyInclusive, maxKeyExclusive, options...))
	if !ok {
		return callContext.Cancel()
	}
	return err
}

func (c *syncClientImpl) Get(ctx context.Context, key string, options ...GetOption) (string, []byte, Version, error) {
	r, ok := client.Await(ctx, c.asyncClient.Get(key, options...))
	if !ok {
		return "", nil, Version{}, ctx.Err()
	}
	return r.Key, r.Value, r.Version, r.Err
}

func (c *syncClientImpl) List(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...ListOption) ([]string, error) {
	// Ends the lists of the other shards when one fails
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch := c.asyncClient.List(ctx, minKeyInclusive, maxKeyExclusive, options...)

	keys := make([]string, 0)
	err := client.Collect(ctx, ch, func(r ListResult) error {
		keys = append(keys, r.Keys...)
		return r.Err
	})
	if err != nil {
		return nil, err
	}
	return keys, nil
}

func (c *syncClientImpl) RangeScan(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...RangeScanOption) <-chan GetResult {
	return c.asyncClient.RangeScan(ctx, minKeyInclusive, maxKeyExclusive, options...)
}

func (c *syncClientImpl) GetSequenceUpdates(ctx context.Context, prefixKey string, options ...GetSequenceUpdatesOption) (<-chan string, error) {
	return c.asyncClient.GetSequenceUpdates(ctx, prefixKey, options...)
}

func (c *syncClientImpl) GetNotifications() (Notifications, error) {
	return c.asyncClient.GetNotifications()
}
