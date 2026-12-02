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
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/pkg/errors"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/multierr"

	"github.com/oxia-db/oxia-client-go/auth"
	"github.com/oxia-db/oxia-client-go/internal/client"
	"github.com/oxia-db/oxia-client-go/internal/common/constant"
	"github.com/oxia-db/oxia-client-go/proto"
)

const (
	DefaultBatchLinger         = 5 * time.Millisecond
	DefaultMaxRequestsPerBatch = 1000
	DefaultMaxBatchSize        = 128 * 1024
	DefaultRequestTimeout      = 30 * time.Second
	DefaultSessionTimeout      = 15 * time.Second
	DefaultNamespace           = constant.DefaultNamespace
)

func defaultIdentity() string {
	return uuid.NewString()
}

// ClientOption is an interface for applying Oxia client options.
type ClientOption interface {
	// apply is used to set a ClientOption value of the options.
	apply(options client.Options) (client.Options, error)
}

func newClientOptions(serviceAddress string, opts ...ClientOption) (client.Options, error) {
	options := client.Options{
		ServiceAddress:      serviceAddress,
		Namespace:           constant.DefaultNamespace,
		BatchLinger:         DefaultBatchLinger,
		MaxRequestsPerBatch: DefaultMaxRequestsPerBatch,
		MaxBatchSize:        DefaultMaxBatchSize,
		RequestTimeout:      DefaultRequestTimeout,
		MeterProvider:       noop.NewMeterProvider(),
		SessionTimeout:      DefaultSessionTimeout,
		Identity:            defaultIdentity(),
	}
	var errs error
	var err error
	for _, o := range opts {
		options, err = o.apply(options)
		if err != nil {
			errs = multierr.Append(errs, err)
		}
	}
	// ======== computed options =========
	defaultTicker := options.SessionTimeout / 10
	if defaultTicker > options.SessionKeepAliveTicker {
		options.SessionKeepAliveTicker = defaultTicker
	}
	return options, errs
}

type clientOptionFunc func(client.Options) (client.Options, error)

func (f clientOptionFunc) apply(c client.Options) (client.Options, error) {
	return f(c)
}

// WithNamespace set the Oxia namespace to be used for this client.
// If not set, the client will be using the `default` namespace.
func WithNamespace(namespace string) ClientOption {
	return clientOptionFunc(func(options client.Options) (client.Options, error) {
		if namespace == "" {
			return options, ErrInvalidOptionNamespace
		}
		options.Namespace = namespace
		return options, nil
	})
}

// WithBatchLinger defines how long the batcher will wait before sending a batched request. The value must be greater
// than or equal to zero. A value of zero will disable linger, effectively disabling batching.
func WithBatchLinger(batchLinger time.Duration) ClientOption {
	return clientOptionFunc(func(options client.Options) (client.Options, error) {
		if batchLinger < 0 {
			return options, ErrInvalidOptionBatchLinger
		}
		options.BatchLinger = batchLinger
		return options, nil
	})
}

// WithMaxRequestsPerBatch defines how many individual requests a batch can contain before the batched request is sent.
// The value must be greater than zero. A value of one will effectively disable batching.
func WithMaxRequestsPerBatch(maxRequestsPerBatch int) ClientOption {
	return clientOptionFunc(func(options client.Options) (client.Options, error) {
		if maxRequestsPerBatch <= 0 {
			return options, ErrInvalidOptionMaxRequestsPerBatch
		}
		options.MaxRequestsPerBatch = maxRequestsPerBatch
		return options, nil
	})
}

func WithRequestTimeout(requestTimeout time.Duration) ClientOption {
	return clientOptionFunc(func(options client.Options) (client.Options, error) {
		if requestTimeout <= 0 {
			return options, ErrInvalidOptionRequestTimeout
		}
		options.RequestTimeout = requestTimeout
		return options, nil
	})
}

func WithMeterProvider(meterProvider metric.MeterProvider) ClientOption {
	return clientOptionFunc(func(options client.Options) (client.Options, error) {
		if meterProvider == nil {
			options.MeterProvider = noop.NewMeterProvider()
		} else {
			options.MeterProvider = meterProvider
		}
		return options, nil
	})
}

// WithGlobalMeterProvider instructs the Oxia client to use the global OpenTelemetry MeterProvider.
func WithGlobalMeterProvider() ClientOption {
	return WithMeterProvider(otel.GetMeterProvider())
}

// WithSessionTimeout specifies the session timeout to.
func WithSessionTimeout(sessionTimeout time.Duration) ClientOption {
	return clientOptionFunc(func(options client.Options) (client.Options, error) {
		if sessionTimeout <= 0 {
			return options, ErrInvalidOptionSessionTimeout
		}
		options.SessionTimeout = sessionTimeout
		return options, nil
	})
}

func WithIdentity(identity string) ClientOption {
	return clientOptionFunc(func(options client.Options) (client.Options, error) {
		if identity == "" {
			return options, ErrInvalidOptionIdentity
		}
		options.Identity = identity
		return options, nil
	})
}

func WithTLS(tlsConf *tls.Config) ClientOption {
	return clientOptionFunc(func(options client.Options) (client.Options, error) {
		if tlsConf == nil {
			return options, ErrInvalidOptionTLS
		}
		options.TLS = tlsConf
		return options, nil
	})
}

func WithAuthentication(authentication auth.Authentication) ClientOption {
	return clientOptionFunc(func(options client.Options) (client.Options, error) {
		if authentication == nil {
			return options, ErrInvalidOptionAuthentication
		}
		options.Authentication = authentication
		return options, nil
	})
}

func WithFailureInjection(failures []Failure) ClientOption {
	return clientOptionFunc(func(options client.Options) (client.Options, error) {
		options.DizzyShardManager = slices.Contains(failures, DizzyShardManager)
		return options, nil
	})
}

// WithSessionKeepAliveTicker is an internal API used to control the duration
// of the session keep-alive ticker. This is for experimental use only.
func WithSessionKeepAliveTicker(ticker time.Duration) ClientOption {
	return clientOptionFunc(func(options client.Options) (client.Options, error) {
		options.SessionKeepAliveTicker = ticker
		return options, nil
	})
}

// BaseOption is an option that applies to all the client operations.
type BaseOption interface {
	PutOption
	GetOption
	DeleteOption
	DeleteRangeOption
	ListOption
	RangeScanOption
	GetSequenceUpdatesOption
}

// --------------------------------------------------------------------------------------------

type partitionKeyOpt struct {
	partitionKey *string
}

func (o *partitionKeyOpt) applyPut(opts *client.PutOptions) {
	opts.PartitionKey = o.partitionKey
}

func (o *partitionKeyOpt) applyDelete(opts *client.DeleteOptions) {
	opts.PartitionKey = o.partitionKey
}

func (o *partitionKeyOpt) applyDeleteRange(opts *client.DeleteRangeOptions) {
	opts.PartitionKey = o.partitionKey
}

func (o *partitionKeyOpt) applyGet(opts *client.GetOptions) {
	opts.PartitionKey = o.partitionKey
}

func (o *partitionKeyOpt) applyList(opts *client.ListOptions) {
	opts.PartitionKey = o.partitionKey
}

func (o *partitionKeyOpt) applyRangeScan(opts *client.RangeScanOptions) {
	opts.PartitionKey = o.partitionKey
}

func (o *partitionKeyOpt) applyGetSequenceUpdates(opts *client.GetSequenceUpdatesOptions) {
	opts.PartitionKey = o.partitionKey
}

// PartitionKey overrides the partition routing with the specified `partitionKey` instead
// of the regular record key.
// Records with the same partitionKey will always be guaranteed to be co-located in the
// same Oxia shard.
func PartitionKey(partitionKey string) BaseOption {
	return &partitionKeyOpt{
		partitionKey: &partitionKey,
	}
}

// GetOption represents an option for the [SyncClient.Get] operation.
type GetOption interface {
	applyGet(opts *client.GetOptions)
}

func newGetOptions(opts []GetOption) *client.GetOptions {
	getOpts := &client.GetOptions{
		IncludeValue: true,
	}
	for _, opt := range opts {
		opt.applyGet(getOpts)
	}
	return getOpts
}

type getComparisonType struct {
	comparisonType proto.KeyComparisonType
}

func (t *getComparisonType) applyGet(opts *client.GetOptions) {
	opts.ComparisonType = t.comparisonType
}

// ComparisonEqual sets the Get() operation to compare the stored key for equality.
func ComparisonEqual() GetOption {
	return &getComparisonType{proto.KeyComparisonType_EQUAL}
}

// ComparisonFloor option will make the get operation to search for the record whose
// key is the highest key <= to the supplied key.
func ComparisonFloor() GetOption {
	return &getComparisonType{proto.KeyComparisonType_FLOOR}
}

// ComparisonCeiling option will make the get operation to search for the record whose
// key is the lowest key >= to the supplied key.
func ComparisonCeiling() GetOption {
	return &getComparisonType{proto.KeyComparisonType_CEILING}
}

// ComparisonLower option will make the get operation to search for the record whose
// key is strictly < to the supplied key.
func ComparisonLower() GetOption {
	return &getComparisonType{proto.KeyComparisonType_LOWER}
}

// ComparisonHigher option will make the get operation to search for the record whose
// key is strictly > to the supplied key.
func ComparisonHigher() GetOption {
	return &getComparisonType{proto.KeyComparisonType_HIGHER}
}

type includeValue struct {
	includeValue bool
}

func (t *includeValue) applyGet(opts *client.GetOptions) {
	opts.IncludeValue = t.includeValue
}

func (t *includeValue) applyRangeScan(opts *client.RangeScanOptions) {
	opts.IncludeValue = t.includeValue
}

// ReadOption is an option of the operations that read records: Get and RangeScan.
type ReadOption interface {
	GetOption
	RangeScanOption
}

// IncludeValue includes or excludes the values of the records that Get and RangeScan return. Without
// the values, they return the keys and the versions. Older servers send the values of a RangeScan
// anyway, and the client drops them.
func IncludeValue(include bool) ReadOption {
	return &includeValue{
		includeValue: include,
	}
}

// PutOption represents an option for the [SyncClient.Put] operation.
type PutOption interface {
	applyPut(opts *client.PutOptions)
}

func newPutOptions(opts []PutOption) (*client.PutOptions, error) {
	putOpts := &client.PutOptions{}
	for _, opt := range opts {
		opt.applyPut(putOpts)
	}

	for _, secondaryIndex := range putOpts.SecondaryIndexes {
		if strings.IndexByte(secondaryIndex.IndexName, '/') >= 0 {
			return nil, errors.Wrapf(ErrInvalidOptions,
				"secondary index name %q must not contain '/'", secondaryIndex.IndexName)
		}
	}

	if len(putOpts.SequenceKeysDeltas) > 0 {
		if putOpts.PartitionKey == nil {
			return nil, errors.Wrap(ErrInvalidOptions, "usage of sequential keys requires PartitionKey() to be set")
		}

		if putOpts.ExpectedVersionId != nil {
			return nil, errors.Wrap(ErrInvalidOptions, "usage of sequential keys does not allow to specify an ExpectedVersionId")
		}

		if putOpts.SequenceKeysDeltas[0] == 0 {
			return nil, errors.Wrap(ErrInvalidOptions, "first delta in sequence keys delta must always be > 0")
		}
	}

	return putOpts, nil
}

// ExpectedRecordNotExists Marks that the put operation should only be successful
// if the record does not exist yet.
func ExpectedRecordNotExists() PutOption {
	return &expectedVersionId{VersionIdNotExists}
}

type ephemeral struct{}

var ephemeralFlag = &ephemeral{}

func (*ephemeral) applyPut(opts *client.PutOptions) {
	opts.Ephemeral = true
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
	return ephemeralFlag
}

type sequenceKeysDeltas struct {
	sequenceKeysDeltas []uint64
}

func (s *sequenceKeysDeltas) applyPut(opts *client.PutOptions) {
	opts.SequenceKeysDeltas = s.sequenceKeysDeltas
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
	return &sequenceKeysDeltas{delta}
}

type secondaryIdxOption struct {
	indexName    string
	secondaryKey string
}

func (s *secondaryIdxOption) applyPut(opts *client.PutOptions) {
	opts.SecondaryIndexes = append(opts.SecondaryIndexes, &proto.SecondaryIndex{
		IndexName:    s.indexName,
		SecondaryKey: s.secondaryKey,
	})
}

// SecondaryIndex lets users specify additional keys to index the record.
// Index names must not contain '/' and can be used in [UseIndex] options.
// Secondary keys are not required to be unique.
// Multiple secondary indexes can be passed on the same record, even
// reusing multiple times the same indexName.
func SecondaryIndex(indexName string, secondaryKey string) PutOption {
	return &secondaryIdxOption{indexName, secondaryKey}
}

// DeleteOption represents an option for the [SyncClient.Delete] operation.
type DeleteOption interface {
	PutOption
	applyDelete(opts *client.DeleteOptions)
}

func newDeleteOptions(opts []DeleteOption) *client.DeleteOptions {
	deleteOpts := &client.DeleteOptions{}
	for _, opt := range opts {
		opt.applyDelete(deleteOpts)
	}
	return deleteOpts
}

// ExpectedVersionId Marks that the operation should only be successful
// if the versionId of the record stored in the server matches the expected one.
func ExpectedVersionId(versionId int64) DeleteOption {
	return &expectedVersionId{versionId}
}

type expectedVersionId struct {
	versionId int64
}

func (e *expectedVersionId) applyPut(opts *client.PutOptions) {
	opts.ExpectedVersionId = &e.versionId
}

func (e *expectedVersionId) applyDelete(opts *client.DeleteOptions) {
	opts.ExpectedVersionId = &e.versionId
}

// DeleteRangeOption represents an option for the [SyncClient.Delete] operation.
type DeleteRangeOption interface {
	applyDeleteRange(opts *client.DeleteRangeOptions)
}

func newDeleteRangeOptions(opts []DeleteRangeOption) *client.DeleteRangeOptions {
	deleteRangeOpts := &client.DeleteRangeOptions{}
	for _, opt := range opts {
		opt.applyDeleteRange(deleteRangeOpts)
	}
	return deleteRangeOpts
}

// ListOption represents an option for the [SyncClient.List] operation.
type ListOption interface {
	applyList(opts *client.ListOptions)
	applyRangeScan(opts *client.RangeScanOptions)
	applyGet(opts *client.GetOptions)
}

func newListOptions(opts []ListOption) *client.ListOptions {
	listOpts := &client.ListOptions{}
	for _, opt := range opts {
		opt.applyList(listOpts)
	}
	return listOpts
}

type useIndex struct {
	indexName string
}

func (u *useIndex) applyList(opts *client.ListOptions) {
	opts.SecondaryIndexName = &u.indexName
}

func (u *useIndex) applyRangeScan(opts *client.RangeScanOptions) {
	opts.SecondaryIndexName = &u.indexName
}

func (u *useIndex) applyGet(opts *client.GetOptions) {
	opts.SecondaryIndexName = &u.indexName
}

// UseIndex selects the secondary index used to interpret keys and key ranges
// in Get, List, and RangeScan operations. Index names must not contain '/'.
// Returned record keys remain the corresponding primary keys.
func UseIndex(indexName string) ListOption {
	return &useIndex{indexName}
}

// ///////////////////////////////////////////////////////////////////////////////////

type showInternalKeys struct {
	showInternalKeys bool
}

func (u *showInternalKeys) applyList(opts *client.ListOptions) {
	opts.ShowInternalKeys = u.showInternalKeys
}

func (u *showInternalKeys) applyRangeScan(opts *client.RangeScanOptions) {
	opts.ShowInternalKeys = u.showInternalKeys
}

func (*showInternalKeys) applyGet(*client.GetOptions) {
	// No-op
}

// ShowInternalKeys controls where to list Oxia's own internal keys.
// By default, only user's keys are returned.
func ShowInternalKeys(show bool) ListOption {
	return &showInternalKeys{show}
}

// ///////////////////////////////////////////////////////////////////////////////////

type endInclusive struct{}

func (endInclusive) applyList(opts *client.ListOptions) {
	opts.EndInclusive = true
}

func (endInclusive) applyRangeScan(opts *client.RangeScanOptions) {
	opts.EndInclusive = true
}

func (endInclusive) applyGet(*client.GetOptions) {
	// No-op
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
	return endInclusive{}
}

// RangeScanOption represents an option for the [SyncClient.RangeScan] operation.
type RangeScanOption interface {
	applyRangeScan(opts *client.RangeScanOptions)
}

func newRangeScanOptions(opts []RangeScanOption) *client.RangeScanOptions {
	rangeScanOpts := &client.RangeScanOptions{IncludeValue: true}
	for _, opt := range opts {
		opt.applyRangeScan(rangeScanOpts)
	}
	return rangeScanOpts
}

// GetSequenceUpdatesOption represents an option for the [SyncClient.GetSequenceUpdates] operation.
type GetSequenceUpdatesOption interface {
	applyGetSequenceUpdates(opts *client.GetSequenceUpdatesOptions)
}

func newGetSequenceUpdatesOptions(opts []GetSequenceUpdatesOption) *client.GetSequenceUpdatesOptions {
	getSequenceUpdatesOptions := &client.GetSequenceUpdatesOptions{}
	for _, opt := range opts {
		opt.applyGetSequenceUpdates(getSequenceUpdatesOptions)
	}
	return getSequenceUpdatesOptions
}
