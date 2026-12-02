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

package client

import (
	"context"
	"fmt"
	"sync"
	"unicode/utf8"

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

type clientImpl struct {
	sync.Mutex
	options           clientOptions
	shardManager      shard.Manager
	writeBatchManager *batch.WriteManager
	readBatchManager  *batch.Manager
	executor          rpc.Executor
	sessions          *sessions
	notifications     []*notifications

	rpcProvider rpc.Provider
	ctx         context.Context
	cancel      context.CancelFunc
}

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
	var err error
	options, err := newClientOptions(serviceAddress, opts...)
	if err != nil {
		return nil, err
	}

	var grpcDialOptions []grpc.DialOption
	if options.resolver != nil {
		grpcDialOptions = append(grpcDialOptions, grpc.WithResolvers(&grpcResolverBuilder{sr: options.resolver}))
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &clientImpl{
		options: options,
		ctx:     ctx,
		cancel:  cancel,
	}

	var shardManager shard.Manager
	rpcProvider := rpc.NewProvider(ctx, options.namespace, options.tls, options.authentication, options.serviceAddress, func() shard.Manager {
		return shardManager
	}, grpcDialOptions...)

	batcherFactory := batch.NewBatcherFactory(
		rpcProvider,
		options.namespace,
		options.batchLinger,
		options.maxRequestsPerBatch,
		metrics.NewMetrics(options.meterProvider),
		options.requestTimeout)
	batcherFactory.WriteRerouter = c.rerouteWrites
	batcherFactory.ReadRerouter = c.rerouteReads
	// The shard manager tells the write batchers when shards are replaced
	c.writeBatchManager = batch.NewWriteManager(ctx, func(ctx context.Context, shard *int64) commonbatch.Batcher {
		return batcherFactory.NewWriteBatcher(ctx, shard, options.maxBatchSize)
	}, c.forwardWrite)

	if options.dizzyShardManager {
		shardManager, err = shard.NewDizzyManager(shard.NewStrategy(), rpcProvider, serviceAddress,
			options.namespace, options.requestTimeout, c.writeBatchManager.ShardsReplaced)
	} else {
		shardManager, err = shard.NewManager(shard.NewStrategy(), rpcProvider, serviceAddress,
			options.namespace, options.requestTimeout, c.writeBatchManager.ShardsReplaced)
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
func (c *clientImpl) rerouteWrites(removedShardId int64, puts []model.PutCall, deletes []model.DeleteCall,
	deleteRanges []model.DeleteRangeCall) {
	for _, call := range model.InOpIndexOrder(puts, deletes, deleteRanges) {
		c.sendToSuccessors(removedShardId, call, c.writeBatchManager.HandOff)
	}
}

// forwardWrite sends a call that was routed to a shard with the shard map from
// before the shard was removed to the shards that replaced it.
func (c *clientImpl) forwardWrite(removedShardId int64, call any) {
	c.sendToSuccessors(removedShardId, call, c.writeBatchManager.Add)
}

// sendToSuccessors sends a call for a removed shard to the shard that replaced
// it for the call's key, or, for a delete range without a partition key, to all
// the shards that replaced it.
func (c *clientImpl) sendToSuccessors(removedShardId int64, call any, send func(shardId int64, call any)) {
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
func (c *clientImpl) sendDeleteRangeToSuccessors(removedShardId int64, call model.DeleteRangeCall,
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

func (c *clientImpl) rerouteReads(gets []model.GetCall) {
	for _, get := range gets {
		shardId := c.shardManager.Get(get.PartitionKeyOrKey())
		c.readBatchManager.Get(shardId).Add(get)
	}
}

func (c *clientImpl) Close() error {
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

// validateKey checks that a key, or a key range bound, that a write sends is
// valid UTF-8, as proto3 requires for strings. The server doesn't check it, and
// its key encoders store a key that isn't on another key: e.g. with the natural
// key sorting, "\xff\xffoxia/term" is stored on the internal key "__oxia/term".
func validateKey(key string) error {
	if !utf8.ValidString(key) {
		return errors.Wrapf(ErrInvalidOptions, "key %q is not valid UTF-8", key)
	}
	return nil
}

func (c *clientImpl) Put(key string, value []byte, options ...PutOption) <-chan PutResult {
	ch := make(chan PutResult, 1)

	callback := func(response *proto.PutResponse, err error) {
		if err != nil {
			ch <- PutResult{Err: err}
		} else {
			ch <- toPutResult(key, response)
		}
		close(ch)
	}

	if err := validateKey(key); err != nil {
		callback(nil, err)
		return ch
	}
	opts, err := newPutOptions(options)
	if err != nil {
		callback(nil, err)
		return ch
	}

	putCall := model.PutCall{
		Key:                key,
		Value:              value,
		ExpectedVersionId:  opts.expectedVersion,
		SequenceKeysDeltas: opts.sequenceKeysDeltas,
		PartitionKey:       opts.partitionKey,
		CallContext:        opts.callContext,
		Callback:           callback,
		SecondaryIndexes:   toSecondaryIndexes(opts.secondaryIndexes),
	}
	if opts.ephemeral {
		putCall.ClientIdentity = &c.options.identity
		c.sessions.executeWithSessionId(func() int64 {
			return c.getShardForKey(key, opts)
		}, func(shardId int64, sessionId int64, err error) {
			if err != nil {
				callback(nil, err)
				return
			}
			putCall.SessionId = &sessionId
			c.writeBatchManager.Add(shardId, putCall)
		})
	} else {
		c.writeBatchManager.Add(c.getShardForKey(key, opts), putCall)
	}
	return ch
}

func (c *clientImpl) Delete(key string, options ...DeleteOption) <-chan error {
	ch := make(chan error, 1)
	callback := func(response *proto.DeleteResponse, err error) {
		if err != nil {
			ch <- err
		} else {
			ch <- toDeleteResult(response)
		}
		close(ch)
	}
	if err := validateKey(key); err != nil {
		callback(nil, err)
		return ch
	}
	opts := newDeleteOptions(options)
	shardId := c.getShardForKey(key, opts)
	c.writeBatchManager.Add(shardId, model.DeleteCall{
		Key:               key,
		ExpectedVersionId: opts.expectedVersion,
		PartitionKey:      opts.partitionKey,
		CallContext:       opts.callContext,
		Callback:          callback,
	})
	return ch
}

func (c *clientImpl) DeleteRange(minKeyInclusive string, maxKeyExclusive string, options ...DeleteRangeOption) <-chan error {
	ch := make(chan error, 1)
	for _, bound := range []string{minKeyInclusive, maxKeyExclusive} {
		if err := validateKey(bound); err != nil {
			ch <- err
			close(ch)
			return ch
		}
	}
	opts := newDeleteRangeOptions(options)
	if opts.partitionKey != nil {
		shardId := c.getShardForKey("", opts)
		c.doSingleShardDeleteRange(shardId, minKeyInclusive, maxKeyExclusive, opts.partitionKey, opts.callContext, ch)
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
			CallContext: opts.callContext,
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

func (c *clientImpl) doSingleShardDeleteRange(shardId int64, minKeyInclusive string, maxKeyExclusive string,
	partitionKey *string, callContext *model.CallContext, ch chan error) {
	c.writeBatchManager.Add(shardId, model.DeleteRangeCall{
		MinKeyInclusive: minKeyInclusive,
		MaxKeyExclusive: maxKeyExclusive,
		PartitionKey:    partitionKey,
		CallContext:     callContext,
		Callback: func(response *proto.DeleteRangeResponse, err error) {
			if err != nil {
				ch <- err
			} else {
				ch <- toDeleteRangeResult(response)
			}

			close(ch)
		},
	})
}

func (c *clientImpl) Get(key string, options ...GetOption) <-chan GetResult {
	ch := make(chan GetResult, 1)

	opts := newGetOptions(options)
	if opts.partitionKey == nil && //
		(opts.comparisonType != proto.KeyComparisonType_EQUAL ||
			opts.secondaryIndexName != nil) {
		c.doMultiShardGet(key, opts, ch)
	} else {
		c.doSingleShardGet(key, opts, ch)
	}

	return ch
}

func (c *clientImpl) doSingleShardGet(key string, opts *getOptions, ch chan GetResult) {
	shardId := c.getShardForKey(key, opts)
	c.readBatchManager.Get(shardId).Add(model.GetCall{
		Key:                key,
		ComparisonType:     opts.comparisonType,
		IncludeValue:       opts.includeValue,
		SecondaryIndexName: opts.secondaryIndexName,
		PartitionKey:       opts.partitionKey,
		Callback: func(response *proto.GetResponse, err error) {
			ch <- toGetResult(response, key, err)
			close(ch)
		},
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
func (c *clientImpl) doMultiShardGet(key string, options *getOptions, ch chan GetResult) {
	if err := validateComparisonType(options.comparisonType); err != nil {
		ch <- toGetResult(nil, key, err)
		close(ch)
		return
	}

	shards := c.shardManager.GetAll()
	callback := multiShardGetCallback(key, options.comparisonType, c.keyOrder(), len(shards), ch)

	for _, shardId := range shards {
		c.readBatchManager.Get(shardId).Add(model.GetCall{
			Key:                key,
			ComparisonType:     options.comparisonType,
			IncludeValue:       options.includeValue,
			SecondaryIndexName: options.secondaryIndexName,
			Callback:           callback,
		})
	}
}

// multiShardGetCallback aggregates the per-shard responses of a multi-shard
// get: the first error wins and terminates the result channel, discarding the
// remaining responses; otherwise the best response for the comparison type is
// selected once every shard has responded.
func multiShardGetCallback(key string, comparisonType proto.KeyComparisonType, order keyorder.Order, numShards int,
	ch chan GetResult) func(*proto.GetResponse, error) {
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
			ch <- toGetResult(nil, key, err)
			close(ch)
			counter = 0
			return
		}

		selected = selectResponse(comparisonType, order, selected, response)

		counter--
		if counter == 0 {
			ch <- toGetResult(selected, key, nil)
			close(ch)
		}
	}
}

func (c *clientImpl) listFromShard(ctx context.Context, minKeyInclusive string, maxKeyExclusive string,
	opts *listOptions, shardId int64, ch chan<- ListResult) {
	request := &proto.ListRequest{
		Shard:               &shardId,
		StartInclusive:      minKeyInclusive,
		EndExclusive:        maxKeyExclusive,
		SecondaryIndexName:  opts.secondaryIndexName,
		IncludeInternalKeys: opts.showInternalKeys,
		EndInclusive:        opts.endInclusive,
	}

	retryCtx, cancel := context.WithTimeout(ctx, c.options.requestTimeout)
	defer cancel()

	// Once ctx is done, the caller may have stopped reading: drop the results
	// instead of waiting forever to send them
	send := func(result ListResult) {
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
			send(ListResult{Keys: response.Keys})
		}
		return nil
	})
	if err == nil && request.EndInclusive && !responded {
		err = ErrEndInclusiveUnsupported
	}
	if err != nil {
		send(ListResult{Err: err})
	}
}

func (c *clientImpl) List(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...ListOption) <-chan ListResult {
	ch := make(chan ListResult)

	opts := newListOptions(options)
	if opts.partitionKey != nil {
		// If the partition key is specified, we only need to make the request to one shard
		shardId := c.getShardForKey("", opts)
		go func() {
			c.listFromShard(ctx, minKeyInclusive, maxKeyExclusive, opts, shardId, ch)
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
				c.listFromShard(ctx, minKeyInclusive, maxKeyExclusive, opts, shardIdPtr, ch)
			})
		}

		go func() {
			wg.Wait()
			close(ch)
		}()
	}

	return ch
}

// rangeScanFromShard passes each record of the shard to onResult, with its
// secondary key when the scan uses an index, or the error of the scan.
func (c *clientImpl) rangeScanFromShard(ctx context.Context, minKeyInclusive string, maxKeyExclusive string,
	opts *rangeScanOptions, shardId int64, onResult func(result GetResult, secondaryIndexKey *string)) {
	request := &proto.RangeScanRequest{
		Shard:               &shardId,
		StartInclusive:      minKeyInclusive,
		EndExclusive:        maxKeyExclusive,
		SecondaryIndexName:  opts.secondaryIndexName,
		IncludeInternalKeys: opts.showInternalKeys,
		EndInclusive:        opts.endInclusive,
	}
	if !opts.includeValue {
		request.IncludeValues = new(false)
	}

	retryCtx, cancel := context.WithTimeout(ctx, c.options.requestTimeout)
	defer cancel()

	// As for a list, the responses say whether the leader included the end
	responded := false
	err := c.executor.ExecuteRangeScan(retryCtx, request, func(response *proto.RangeScanResponse) error {
		if request.EndInclusive && !response.EndInclusive {
			return ErrEndInclusiveUnsupported
		}
		responded = true
		for _, record := range response.Records {
			if !opts.includeValue {
				record.Value = nil
			}
			onResult(toGetResult(record, "", nil), record.SecondaryIndexKey)
		}
		return nil
	})
	if err == nil && request.EndInclusive && !responded {
		err = ErrEndInclusiveUnsupported
	}
	if err != nil {
		onResult(GetResult{Err: err}, nil)
	}
}

func (c *clientImpl) RangeScan(ctx context.Context, minKeyInclusive string, maxKeyExclusive string, options ...RangeScanOption) <-chan GetResult {
	outCh := make(chan GetResult, 100)

	opts := newRangeScanOptions(options)
	if opts.partitionKey != nil {
		// If the partition key is specified, we only need to make the request to one shard
		shardId := c.getShardForKey("", opts)
		go func() {
			stopped := false
			c.rangeScanFromShard(ctx, minKeyInclusive, maxKeyExclusive, opts, shardId,
				func(result GetResult, _ *string) { stopped = stopped || !rangescan.Send(ctx, outCh, result) })
			if stopped {
				rangescan.SendLast(outCh, GetResult{Err: ctx.Err()})
			}
			close(outCh)
		}()
	} else {
		// Do the list on all shards and aggregate the responses
		shardIDs := c.shardManager.GetAll()
		channels := make([]chan rangescan.Result[GetResult], len(shardIDs))
		scanCtx, cancel := context.WithCancel(ctx)

		for i, shardId := range shardIDs {
			shardIdPtr := shardId
			ch := make(chan rangescan.Result[GetResult])
			channels[i] = ch
			go func() {
				c.rangeScanFromShard(scanCtx, minKeyInclusive, maxKeyExclusive, opts, shardIdPtr,
					func(result GetResult, secondaryIndexKey *string) {
						ch <- rangescan.Result[GetResult]{
							Value:             result,
							Key:               result.Key,
							SecondaryIndexKey: secondaryIndexKey,
							Err:               result.Err,
						}
					})
				close(ch)
			}()
		}

		go func() {
			rangescan.Merge(ctx, c.keyOrder(), channels, outCh, func(err error) GetResult { return GetResult{Err: err} })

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

func (c *clientImpl) GetSequenceUpdates(ctx context.Context, prefixKey string, options ...GetSequenceUpdatesOption) (<-chan string, error) {
	opts := newGetSequenceUpdatesOptions(options)
	if opts.partitionKey == nil {
		return nil, errors.Wrap(ErrInvalidOptions, "partitionKey is required")
	}

	return sequence.NewUpdates(ctx, c.ctx, prefixKey, *opts.partitionKey, c.rpcProvider, c.shardManager), nil
}

func (c *clientImpl) closeNotifications() error {
	c.Lock()
	defer c.Unlock()

	var err error
	for _, n := range c.notifications {
		err = multierr.Append(err, n.Close())
	}

	return err
}

func (c *clientImpl) keyOrder() keyorder.Order {
	return keyorder.New(c.shardManager.KeySorting())
}

func (c *clientImpl) getShardForKey(key string, options baseOptionsIf) int64 {
	if options.PartitionKey() != nil {
		return c.shardManager.Get(*options.PartitionKey())
	}

	return c.shardManager.Get(key)
}

func (c *clientImpl) GetNotifications() (Notifications, error) {
	nm, err := newNotifications(c.ctx, c.options, c.rpcProvider, c.shardManager)
	if err != nil {
		return nil, errors.Wrap(err, "Failed to create notification stream")
	}

	c.Lock()
	defer c.Unlock()
	c.notifications = append(c.notifications, nm)

	return nm, nil
}

func toPutResult(originalKey string, r *proto.PutResponse) PutResult {
	if err := toError(r.Status); err != nil {
		return PutResult{
			Err: err,
		}
	}
	pr := PutResult{
		Version: toVersion(r.Version),
	}

	if r.Key != nil {
		pr.Key = r.GetKey()
	} else {
		pr.Key = originalKey
	}

	return pr
}

func toDeleteResult(r *proto.DeleteResponse) error {
	return toError(r.Status)
}

func toDeleteRangeResult(r *proto.DeleteRangeResponse) error {
	return toError(r.Status)
}

func toGetResult(r *proto.GetResponse, originalKey string, err error) GetResult {
	if err != nil {
		return GetResult{Err: err}
	}

	if err := toError(r.Status); err != nil {
		return GetResult{
			Err: err,
		}
	}
	gr := GetResult{
		Value:   r.Value,
		Version: toVersion(r.Version),
	}

	if r.Key != nil {
		gr.Key = r.GetKey()
	} else {
		gr.Key = originalKey
	}

	return gr
}

func toVersion(version *proto.Version) Version {
	v := Version{
		VersionId:          version.VersionId,
		ModificationsCount: version.ModificationsCount,
		CreatedTimestamp:   version.CreatedTimestamp,
		ModifiedTimestamp:  version.ModifiedTimestamp,
		Ephemeral:          version.SessionId != nil,
	}
	if version.ClientIdentity != nil {
		v.ClientIdentity = *version.ClientIdentity
	}
	if version.SessionId != nil {
		v.SessionId = *version.SessionId
	}

	return v
}

func toError(status proto.Status) error {
	switch status {
	case proto.Status_OK:
		return nil
	case proto.Status_UNEXPECTED_VERSION_ID:
		return ErrUnexpectedVersionId
	case proto.Status_KEY_NOT_FOUND:
		return ErrKeyNotFound
	case proto.Status_INVALID_ARGUMENT:
		return ErrInvalidOptions
	default:
		return ErrUnknownStatus
	}
}

func toSecondaryIndexes(secondaryIndexes []*secondaryIdxOption) (res []*proto.SecondaryIndex) {
	for _, si := range secondaryIndexes {
		res = append(res, &proto.SecondaryIndex{
			IndexName:    si.indexName,
			SecondaryKey: si.secondaryKey,
		})
	}

	return res
}
