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

// Package client implements the client.
package client

import (
	"context"
	"fmt"
	"io"
	"sync"

	"github.com/pkg/errors"
	"go.uber.org/multierr"
	"google.golang.org/grpc"

	"github.com/oxia-db/oxia-client-go/internal/batch"
	commonbatch "github.com/oxia-db/oxia-client-go/internal/common/batch"
	"github.com/oxia-db/oxia-client-go/internal/common/concurrent"
	"github.com/oxia-db/oxia-client-go/internal/common/constant"
	"github.com/oxia-db/oxia-client-go/internal/keyorder"
	"github.com/oxia-db/oxia-client-go/internal/metrics"
	"github.com/oxia-db/oxia-client-go/internal/model"
	"github.com/oxia-db/oxia-client-go/internal/rangescan"
	"github.com/oxia-db/oxia-client-go/internal/rpc"
	"github.com/oxia-db/oxia-client-go/internal/sequence"
	"github.com/oxia-db/oxia-client-go/internal/shard"
	"github.com/oxia-db/oxia-client-go/proto"
)

// ErrEndInclusiveUnsupported is the error of a List or a RangeScan whose
// response, from an older server, leaves the end of the range out.
var ErrEndInclusiveUnsupported = errors.New("the shard does not support an inclusive end of range")

// Client implements the clients of the root package, which defines their API:
// its operations convert their results with the functions they are passed.
type Client struct {
	sync.Mutex
	options           Options
	shardManager      shard.Manager
	writeBatchManager *batch.WriteManager
	readBatchManager  *batch.Manager
	executor          rpc.Executor
	sessions          *sessions
	notifications     []io.Closer

	rpcProvider rpc.Provider
	ctx         context.Context
	cancel      context.CancelFunc
}

// NewClient creates a client with the options, which must be valid.
func NewClient(options Options) (*Client, error) {
	var grpcDialOptions []grpc.DialOption
	if options.Resolver != nil {
		grpcDialOptions = append(grpcDialOptions, grpc.WithResolvers(&grpcResolverBuilder{sr: options.Resolver}))
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{
		options: options,
		ctx:     ctx,
		cancel:  cancel,
	}

	var err error
	var shardManager shard.Manager
	rpcProvider := rpc.NewProvider(ctx, options.Namespace, options.TLS, options.Authentication, options.ServiceAddress, func() shard.Manager {
		return shardManager
	}, grpcDialOptions...)

	batcherFactory := batch.NewBatcherFactory(
		rpcProvider,
		options.Namespace,
		options.BatchLinger,
		options.MaxRequestsPerBatch,
		metrics.NewMetrics(options.MeterProvider),
		options.RequestTimeout)
	batcherFactory.WriteRerouter = c.rerouteWrites
	batcherFactory.ReadRerouter = c.rerouteReads
	// The shard manager tells the write batchers when shards are replaced
	c.writeBatchManager = batch.NewWriteManager(ctx, func(ctx context.Context, shard *int64) commonbatch.Batcher {
		return batcherFactory.NewWriteBatcher(ctx, shard, options.MaxBatchSize)
	}, c.forwardWrite)

	if options.DizzyShardManager {
		shardManager, err = shard.NewDizzyManager(shard.NewStrategy(), rpcProvider, options.ServiceAddress,
			options.Namespace, options.RequestTimeout, c.writeBatchManager.ShardsReplaced)
	} else {
		shardManager, err = shard.NewManager(shard.NewStrategy(), rpcProvider, options.ServiceAddress,
			options.Namespace, options.RequestTimeout, c.writeBatchManager.ShardsReplaced)
	}
	if err != nil {
		cancel()
		_ = rpcProvider.Close()
		return nil, err
	}
	c.rpcProvider = rpcProvider
	c.shardManager = shardManager

	c.readBatchManager = batch.NewManager(ctx, batcherFactory.NewReadBatcher)
	c.executor = rpcProvider

	c.sessions = newSessions(c.ctx, c.shardManager, c.rpcProvider, c.options)

	return c, nil
}

// rerouteWrites hands off the calls of a batch that failed because its shard
// was removed from the shard map to the shards that replaced it, in their
// original order. Those shards hold the calls issued after the shard map
// changed until the removed shard has handed off all its calls.
func (c *Client) rerouteWrites(removedShardId int64, puts []model.PutCall, deletes []model.DeleteCall,
	deleteRanges []model.DeleteRangeCall) {
	for _, call := range model.InOpIndexOrder(puts, deletes, deleteRanges) {
		c.sendToSuccessors(removedShardId, call, c.writeBatchManager.HandOff)
	}
}

// forwardWrite sends a call that was routed to a shard with the shard map from
// before the shard was removed to the shards that replaced it.
func (c *Client) forwardWrite(removedShardId int64, call any) {
	c.sendToSuccessors(removedShardId, call, c.writeBatchManager.Add)
}

// sendToSuccessors sends a call for a removed shard to the shard that replaced
// it for the call's key, or, for a delete range without a partition key, to all
// the shards that replaced it.
func (c *Client) sendToSuccessors(removedShardId int64, call any, send func(shardId int64, call any)) {
	var key string
	var fail func(error)
	switch call := call.(type) {
	case model.PutCall:
		key, fail = call.PartitionKeyOrKey(), func(err error) { call.Callback(nil, err) }
	case model.DeleteCall:
		key, fail = call.PartitionKeyOrKey(), func(err error) { call.Callback(nil, err) }
	case model.DeleteRangeCall:
		if call.PartitionKey == nil {
			c.sendDeleteRangeToSuccessors(removedShardId, call, send)
			return
		}
		key, fail = *call.PartitionKey, func(err error) { call.Callback(nil, err) }
	default:
		panic("invalid call")
	}

	if shardId, ok := c.shardManager.GetSuccessor(removedShardId, key); ok {
		send(shardId, call)
	} else {
		fail(constant.ErrShardNotFound)
	}
}

// sendDeleteRangeToSuccessors sends a delete range without a partition key
// that was sent to a removed shard. The other shards got their own copy of the
// delete range when it was issued, so it only goes to the shards that replaced
// the removed one.
func (c *Client) sendDeleteRangeToSuccessors(removedShardId int64, call model.DeleteRangeCall,
	send func(shardId int64, call any)) {
	successors := c.shardManager.GetSuccessors(removedShardId)
	if len(successors) == 0 {
		call.Callback(nil, constant.ErrShardNotFound)
		return
	}
	call.Callback = multiShardDeleteRangeCallback(len(successors), call.Callback)
	for _, shardId := range successors {
		send(shardId, call)
	}
}

// multiShardDeleteRangeCallback invokes the callback once for a delete range
// sent to multiple shards: with the first failure, discarding the remaining
// responses, or otherwise with the OK response once every shard has responded.
func multiShardDeleteRangeCallback(numShards int,
	callback func(*proto.DeleteRangeResponse, error)) func(*proto.DeleteRangeResponse, error) {
	m := sync.Mutex{}
	counter := numShards

	return func(response *proto.DeleteRangeResponse, err error) {
		m.Lock()
		if counter == 0 {
			// Response already sent, nothing to do
			m.Unlock()
			return
		}
		if err != nil || response.Status != proto.Status_OK {
			counter = 0
		} else {
			counter--
		}
		done := counter == 0
		m.Unlock()

		if done {
			callback(response, err)
		}
	}
}

func (c *Client) rerouteReads(gets []model.GetCall) {
	for _, get := range gets {
		shardId := c.shardManager.Get(get.PartitionKeyOrKey())
		c.readBatchManager.Get(shardId).Add(get)
	}
}

func (c *Client) Close() error {
	err := multierr.Combine(
		c.sessions.Close(),
		c.writeBatchManager.Close(),
		c.readBatchManager.Close(),
		c.shardManager.Close(),
		c.rpcProvider.Close(),
	)
	c.cancel()

	err = multierr.Append(err, c.closeNotifications())
	return err
}

// Put returns a channel that receives the result of the operation, and is then
// closed: convert makes it from the key of the operation and its outcome.
func Put[T any](c *Client, key string, value []byte, opts *PutOptions,
	convert func(key string, response *proto.PutResponse, err error) T) <-chan T {
	ch := make(chan T, 1)

	callback := func(response *proto.PutResponse, err error) {
		ch <- convert(key, response, err)
		close(ch)
	}

	putCall := model.PutCall{
		Key:                key,
		Value:              value,
		ExpectedVersionId:  opts.ExpectedVersionId,
		SequenceKeysDeltas: opts.SequenceKeysDeltas,
		PartitionKey:       opts.PartitionKey,
		CallContext:        opts.CallContext,
		Callback:           callback,
		SecondaryIndexes:   opts.SecondaryIndexes,
	}
	if opts.Ephemeral {
		putCall.ClientIdentity = &c.options.Identity
		c.sessions.executeWithSessionId(func() int64 {
			return c.getShardForKey(key, opts.PartitionKey)
		}, func(shardId int64, sessionId int64, err error) {
			if err != nil {
				callback(nil, err)
				return
			}
			putCall.SessionId = &sessionId
			c.writeBatchManager.Add(shardId, putCall)
		})
	} else {
		c.writeBatchManager.Add(c.getShardForKey(key, opts.PartitionKey), putCall)
	}
	return ch
}

// Delete returns a channel that receives the error of the operation, and is
// then closed: toError makes it from the status of the response.
func (c *Client) Delete(key string, opts *DeleteOptions, toError func(proto.Status) error) <-chan error {
	ch := make(chan error, 1)
	callback := func(response *proto.DeleteResponse, err error) {
		if err != nil {
			ch <- err
		} else {
			ch <- toError(response.Status)
		}
		close(ch)
	}
	c.writeBatchManager.Add(c.getShardForKey(key, opts.PartitionKey), model.DeleteCall{
		Key:               key,
		ExpectedVersionId: opts.ExpectedVersionId,
		PartitionKey:      opts.PartitionKey,
		CallContext:       opts.CallContext,
		Callback:          callback,
	})
	return ch
}

// DeleteRange returns a channel like the one of Delete.
func (c *Client) DeleteRange(minKeyInclusive string, maxKeyExclusive string, opts *DeleteRangeOptions,
	toError func(proto.Status) error) <-chan error {
	ch := make(chan error, 1)
	if opts.PartitionKey != nil {
		shardId := c.getShardForKey("", opts.PartitionKey)
		c.doSingleShardDeleteRange(shardId, minKeyInclusive, maxKeyExclusive, opts, toError, ch)
		return ch
	}

	// If there is no partition key, we will make the request to delete-range on all the shards
	shardIDs := c.shardManager.GetAll()
	wg := concurrent.NewWaitGroup(len(shardIDs))

	for _, shardId := range shardIDs {
		// chInner := make(chan error, 1)
		c.writeBatchManager.Add(shardId, model.DeleteRangeCall{
			MinKeyInclusive: minKeyInclusive,
			MaxKeyExclusive: maxKeyExclusive,
			// Shared by the calls to all the shards: once one is sent, the
			// others are not dropped anymore
			CallContext: opts.CallContext,
			Callback: func(response *proto.DeleteRangeResponse, err error) {
				if err != nil {
					wg.Fail(err)
					return
				}

				switch response.Status {
				case proto.Status_OK:
					wg.Done()
				default:
					wg.Fail(toError(response.Status))
				}
			},
		})
	}
	go func() {
		ch <- wg.Wait(c.ctx)
		close(ch)
	}()
	return ch
}

func (c *Client) doSingleShardDeleteRange(shardId int64, minKeyInclusive string, maxKeyExclusive string,
	opts *DeleteRangeOptions, toError func(proto.Status) error, ch chan error) {
	c.writeBatchManager.Add(shardId, model.DeleteRangeCall{
		MinKeyInclusive: minKeyInclusive,
		MaxKeyExclusive: maxKeyExclusive,
		PartitionKey:    opts.PartitionKey,
		CallContext:     opts.CallContext,
		Callback: func(response *proto.DeleteRangeResponse, err error) {
			if err != nil {
				ch <- err
			} else {
				ch <- toError(response.Status)
			}

			close(ch)
		},
	})
}

// Get returns a channel like the one of Put.
func Get[T any](c *Client, key string, opts *GetOptions,
	convert func(key string, response *proto.GetResponse, err error) T) <-chan T {
	ch := make(chan T, 1)
	callback := func(response *proto.GetResponse, err error) {
		ch <- convert(key, response, err)
		close(ch)
	}
	if opts.PartitionKey == nil && //
		(opts.ComparisonType != proto.KeyComparisonType_EQUAL ||
			opts.SecondaryIndexName != nil) {
		c.doMultiShardGet(key, opts, callback)
	} else {
		c.doSingleShardGet(key, opts, callback)
	}

	return ch
}

func (c *Client) doSingleShardGet(key string, opts *GetOptions, callback func(*proto.GetResponse, error)) {
	shardId := c.getShardForKey(key, opts.PartitionKey)
	c.readBatchManager.Get(shardId).Add(model.GetCall{
		Key:                key,
		ComparisonType:     opts.ComparisonType,
		IncludeValue:       opts.IncludeValue,
		SecondaryIndexName: opts.SecondaryIndexName,
		PartitionKey:       opts.PartitionKey,
		Callback:           callback,
	})
}

func compareGetResponse(order keyorder.Order, a, b *proto.GetResponse) int {
	if a.SecondaryIndexKey != nil && b.SecondaryIndexKey != nil {
		c := order.Compare(a.GetSecondaryIndexKey(), b.GetSecondaryIndexKey())
		if c != 0 {
			return c
		}
	}
	return order.Compare(a.GetKey(), b.GetKey())
}

func validateComparisonType(c proto.KeyComparisonType) error {
	switch c {
	case proto.KeyComparisonType_EQUAL,
		proto.KeyComparisonType_FLOOR,
		proto.KeyComparisonType_LOWER,
		proto.KeyComparisonType_CEILING,
		proto.KeyComparisonType_HIGHER:
		return nil
	default:
		return fmt.Errorf("unsupported comparison type: %v", c)
	}
}

var keyNotFound = &proto.GetResponse{
	Status: proto.Status_KEY_NOT_FOUND,
}

func selectResponse(kc proto.KeyComparisonType, order keyorder.Order, selected *proto.GetResponse,
	response *proto.GetResponse) *proto.GetResponse {
	if response != nil && response.Status == proto.Status_OK {
		switch kc {
		case proto.KeyComparisonType_EQUAL:
			if selected == keyNotFound {
				selected = response
			}

		case proto.KeyComparisonType_FLOOR, proto.KeyComparisonType_LOWER:
			if selected == keyNotFound || compareGetResponse(order, selected, response) < 0 {
				selected = response
			}

		case proto.KeyComparisonType_CEILING, proto.KeyComparisonType_HIGHER:
			if selected == keyNotFound || compareGetResponse(order, selected, response) > 0 {
				selected = response
			}
		default:
			panic(fmt.Sprintf("unknown comparison type: %v", kc))
		}
	}
	return selected
}

// The keys might get hashed to multiple shards, so we have to check on all shards and then compare the results.
func (c *Client) doMultiShardGet(key string, options *GetOptions, callback func(*proto.GetResponse, error)) {
	if err := validateComparisonType(options.ComparisonType); err != nil {
		callback(nil, err)
		return
	}

	shards := c.shardManager.GetAll()
	shardCallback := multiShardGetCallback(options.ComparisonType, c.keyOrder(), len(shards), callback)

	for _, shardId := range shards {
		c.readBatchManager.Get(shardId).Add(model.GetCall{
			Key:                key,
			ComparisonType:     options.ComparisonType,
			IncludeValue:       options.IncludeValue,
			SecondaryIndexName: options.SecondaryIndexName,
			Callback:           shardCallback,
		})
	}
}

// multiShardGetCallback aggregates the per-shard responses of a multi-shard
// get: the first error wins and completes the get, discarding the
// remaining responses; otherwise the best response for the comparison type is
// selected once every shard has responded.
func multiShardGetCallback(comparisonType proto.KeyComparisonType, order keyorder.Order, numShards int,
	callback func(*proto.GetResponse, error)) func(*proto.GetResponse, error) {
	m := sync.Mutex{}
	counter := numShards
	selected := keyNotFound

	return func(response *proto.GetResponse, err error) {
		m.Lock()
		defer m.Unlock()

		if counter == 0 {
			// Response already sent, nothing to do
			return
		}

		if err != nil {
			callback(nil, err)
			counter = 0
			return
		}

		selected = selectResponse(comparisonType, order, selected, response)

		counter--
		if counter == 0 {
			callback(selected, nil)
		}
	}
}

func listFromShard[T any](ctx context.Context, c *Client, minKeyInclusive string, maxKeyExclusive string,
	opts *ListOptions, convert func(keys []string, err error) T, shardId int64, ch chan<- T) {
	request := &proto.ListRequest{
		Shard:               &shardId,
		StartInclusive:      minKeyInclusive,
		EndExclusive:        maxKeyExclusive,
		SecondaryIndexName:  opts.SecondaryIndexName,
		IncludeInternalKeys: opts.ShowInternalKeys,
		EndInclusive:        opts.EndInclusive,
	}

	retryCtx, cancel := context.WithTimeout(ctx, c.options.RequestTimeout)
	defer cancel()

	// Once ctx is done, the caller may have stopped reading: drop the results
	// instead of waiting forever to send them
	send := func(result T) {
		select {
		case ch <- result:
		case <-ctx.Done():
		}
	}
	// Older servers ignore EndInclusive, and leave the end out: a leader that
	// includes it says so in all its responses, and sends at least one
	responded := false
	err := c.executor.ExecuteList(retryCtx, request, func(response *proto.ListResponse) error {
		if request.EndInclusive && !response.EndInclusive {
			return ErrEndInclusiveUnsupported
		}
		responded = true
		if len(response.Keys) > 0 {
			send(convert(response.Keys, nil))
		}
		return nil
	})
	if err == nil && request.EndInclusive && !responded {
		err = ErrEndInclusiveUnsupported
	}
	if err != nil {
		send(convert(nil, err))
	}
}

// List returns a channel that receives the keys and the errors of the shards,
// converted, and is closed once they all ended, or once ctx is done.
func List[T any](ctx context.Context, c *Client, minKeyInclusive string, maxKeyExclusive string, opts *ListOptions,
	convert func(keys []string, err error) T) <-chan T {
	ch := make(chan T)

	if opts.PartitionKey != nil {
		// If the partition key is specified, we only need to make the request to one shard
		shardId := c.getShardForKey("", opts.PartitionKey)
		go func() {
			listFromShard(ctx, c, minKeyInclusive, maxKeyExclusive, opts, convert, shardId, ch)
			close(ch)
		}()
	} else {
		// Do the list on all shards and aggregate the responses
		shardIDs := c.shardManager.GetAll()

		// The channel is closed once no shard can send to it anymore
		var wg sync.WaitGroup
		for _, shardId := range shardIDs {
			shardIdPtr := shardId
			wg.Go(func() {
				listFromShard(ctx, c, minKeyInclusive, maxKeyExclusive, opts, convert, shardIdPtr, ch)
			})
		}

		go func() {
			wg.Wait()
			close(ch)
		}()
	}

	return ch
}

// rangeScanFromShard passes each record of the shard, or the error of the scan,
// to onResult.
func (c *Client) rangeScanFromShard(ctx context.Context, minKeyInclusive string, maxKeyExclusive string,
	opts *RangeScanOptions, shardId int64, onResult func(record *proto.GetResponse, err error)) {
	request := &proto.RangeScanRequest{
		Shard:               &shardId,
		StartInclusive:      minKeyInclusive,
		EndExclusive:        maxKeyExclusive,
		SecondaryIndexName:  opts.SecondaryIndexName,
		IncludeInternalKeys: opts.ShowInternalKeys,
		EndInclusive:        opts.EndInclusive,
	}
	if !opts.IncludeValue {
		request.IncludeValues = new(false)
	}

	retryCtx, cancel := context.WithTimeout(ctx, c.options.RequestTimeout)
	defer cancel()

	// As for a list, the responses say whether the leader included the end
	responded := false
	err := c.executor.ExecuteRangeScan(retryCtx, request, func(response *proto.RangeScanResponse) error {
		if request.EndInclusive && !response.EndInclusive {
			return ErrEndInclusiveUnsupported
		}
		responded = true
		for _, record := range response.Records {
			if !opts.IncludeValue {
				record.Value = nil
			}
			onResult(record, nil)
		}
		return nil
	})
	if err == nil && request.EndInclusive && !responded {
		err = ErrEndInclusiveUnsupported
	}
	if err != nil {
		onResult(nil, err)
	}
}

// RangeScan returns a channel that receives the records of the shards, or the
// error of the scan, converted, and is then closed.
func RangeScan[T any](ctx context.Context, c *Client, minKeyInclusive string, maxKeyExclusive string,
	opts *RangeScanOptions, convert func(key string, record *proto.GetResponse, err error) T) <-chan T {
	outCh := make(chan T, 100)

	if opts.PartitionKey != nil {
		// If the partition key is specified, we only need to make the request to one shard
		shardId := c.getShardForKey("", opts.PartitionKey)
		go func() {
			c.rangeScanFromShard(ctx, minKeyInclusive, maxKeyExclusive, opts, shardId,
				func(record *proto.GetResponse, err error) { outCh <- convert("", record, err) })
			close(outCh)
		}()
	} else {
		// Do the list on all shards and aggregate the responses
		shardIDs := c.shardManager.GetAll()
		channels := make([]chan rangescan.Result[T], len(shardIDs))
		scanCtx, cancel := context.WithCancel(ctx)

		for i, shardId := range shardIDs {
			shardIdPtr := shardId
			ch := make(chan rangescan.Result[T])
			channels[i] = ch
			go func() {
				c.rangeScanFromShard(scanCtx, minKeyInclusive, maxKeyExclusive, opts, shardIdPtr,
					func(record *proto.GetResponse, err error) {
						result := rangescan.Result[T]{
							Value:  convert("", record, err),
							Key:    record.GetKey(),
							Failed: err != nil || record.GetStatus() != proto.Status_OK,
						}
						if record != nil {
							result.SecondaryIndexKey = record.SecondaryIndexKey
						}
						ch <- result
					})
				close(ch)
			}()
		}

		go func() {
			rangescan.Merge(c.keyOrder(), channels, outCh)

			// The merge stops at the first error: cancel the scans of the other
			// shards, and drain the results they wait to send until they end
			cancel()
			for _, ch := range channels {
				for range ch {
				}
			}
		}()
	}

	return outCh
}

func (c *Client) GetSequenceUpdates(ctx context.Context, prefixKey string, partitionKey string) <-chan string {
	return sequence.NewUpdates(ctx, c.ctx, prefixKey, partitionKey, c.rpcProvider, c.shardManager)
}

func (c *Client) closeNotifications() error {
	c.Lock()
	defer c.Unlock()

	var err error
	for _, n := range c.notifications {
		err = multierr.Append(err, n.Close())
	}

	return err
}

func (c *Client) keyOrder() keyorder.Order {
	return keyorder.New(c.shardManager.KeySorting())
}

func (c *Client) getShardForKey(key string, partitionKey *string) int64 {
	if partitionKey != nil {
		return c.shardManager.Get(*partitionKey)
	}

	return c.shardManager.Get(key)
}

// GetNotifications subscribes to the notifications. The subscription is closed
// with the client. convert is passed a nil notification when the subscription
// missed notifications.
func GetNotifications[T any](c *Client, convert func(key string, notification *proto.Notification) T) (*Notifications[T], error) {
	nm, err := newNotifications(c.ctx, c.options, c.rpcProvider, c.shardManager, convert)
	if err != nil {
		return nil, errors.Wrap(err, "Failed to create notification stream")
	}

	c.Lock()
	defer c.Unlock()
	c.notifications = append(c.notifications, nm)

	return nm, nil
}
