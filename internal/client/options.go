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
	"crypto/tls"
	"strings"
	"time"

	"github.com/pkg/errors"
	"go.opentelemetry.io/otel/metric"

	"github.com/oxia-db/oxia-client-go/auth"
	"github.com/oxia-db/oxia-client-go/internal/model"
	"github.com/oxia-db/oxia-client-go/proto"
)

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

type baseOptions struct {
	partitionKey *string
}

type baseOptionsIf interface {
	PartitionKey() *string
}

func (o *baseOptions) PartitionKey() *string {
	return o.partitionKey
}

// --------------------------------------------------------------------------------------------

type partitionKeyOpt struct {
	partitionKey *string
}

func (o *partitionKeyOpt) applyPut(opts *putOptions) {
	opts.partitionKey = o.partitionKey
}

func (o *partitionKeyOpt) applyDelete(opts *deleteOptions) {
	opts.partitionKey = o.partitionKey
}

func (o *partitionKeyOpt) applyDeleteRange(opts *deleteRangeOptions) {
	opts.partitionKey = o.partitionKey
}

func (o *partitionKeyOpt) applyGet(opts *getOptions) {
	opts.partitionKey = o.partitionKey
}

func (o *partitionKeyOpt) applyList(opts *listOptions) {
	opts.partitionKey = o.partitionKey
}

func (o *partitionKeyOpt) applyRangeScan(opts *rangeScanOptions) {
	opts.partitionKey = o.partitionKey
}

func (o *partitionKeyOpt) applyGetSequenceUpdates(opts *getSequenceUpdatesOptions) {
	opts.partitionKey = o.partitionKey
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

// Options are the options of a client, which the root package sets and checks.
type Options struct {
	ServiceAddress         string
	Namespace              string
	BatchLinger            time.Duration
	MaxRequestsPerBatch    int
	MaxBatchSize           int
	RequestTimeout         time.Duration
	MeterProvider          metric.MeterProvider
	SessionTimeout         time.Duration
	Identity               string
	TLS                    *tls.Config
	Authentication         auth.Authentication
	SessionKeepAliveTicker time.Duration
	FailureInjection       []Failure
	Resolver               ServiceResolver
}

type getOptions struct {
	baseOptions
	listOptions
	comparisonType proto.KeyComparisonType
	includeValue   bool
}

// GetOption represents an option for the [SyncClient.Get] operation.
type GetOption interface {
	applyGet(opts *getOptions)
}

func newGetOptions(opts []GetOption) *getOptions {
	getOpts := &getOptions{
		includeValue: true,
	}
	for _, opt := range opts {
		opt.applyGet(getOpts)
	}
	return getOpts
}

type getComparisonType struct {
	comparisonType proto.KeyComparisonType
}

func (t *getComparisonType) applyGet(opts *getOptions) {
	opts.comparisonType = t.comparisonType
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

func (t *includeValue) applyGet(opts *getOptions) {
	opts.includeValue = t.includeValue
}

func (t *includeValue) applyRangeScan(opts *rangeScanOptions) {
	opts.includeValue = t.includeValue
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

type putOptions struct {
	baseOptions
	expectedVersion    *int64
	ephemeral          bool
	sequenceKeysDeltas []uint64
	secondaryIndexes   []*secondaryIdxOption
	callContext        *model.CallContext
}

// PutOption represents an option for the [SyncClient.Put] operation.
type PutOption interface {
	applyPut(opts *putOptions)
}

func newPutOptions(opts []PutOption) (*putOptions, error) {
	putOpts := &putOptions{}
	for _, opt := range opts {
		opt.applyPut(putOpts)
	}

	for _, secondaryIndex := range putOpts.secondaryIndexes {
		if strings.IndexByte(secondaryIndex.indexName, '/') >= 0 {
			return nil, errors.Wrapf(ErrInvalidOptions,
				"secondary index name %q must not contain '/'", secondaryIndex.indexName)
		}
	}

	if len(putOpts.sequenceKeysDeltas) > 0 {
		if putOpts.partitionKey == nil {
			return nil, errors.Wrap(ErrInvalidOptions, "usage of sequential keys requires PartitionKey() to be set")
		}

		if putOpts.expectedVersion != nil {
			return nil, errors.Wrap(ErrInvalidOptions, "usage of sequential keys does not allow to specify an ExpectedVersionId")
		}

		if putOpts.sequenceKeysDeltas[0] == 0 {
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

func (*ephemeral) applyPut(opts *putOptions) {
	opts.ephemeral = true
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

func (s *sequenceKeysDeltas) applyPut(opts *putOptions) {
	opts.sequenceKeysDeltas = s.sequenceKeysDeltas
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

func (s *secondaryIdxOption) applyPut(opts *putOptions) {
	opts.secondaryIndexes = append(opts.secondaryIndexes, s)
}

// SecondaryIndex lets users specify additional keys to index the record.
// Index names must not contain '/' and can be used in [UseIndex] options.
// Secondary keys are not required to be unique.
// Multiple secondary indexes can be passed on the same record, even
// reusing multiple times the same indexName.
func SecondaryIndex(indexName string, secondaryKey string) PutOption {
	return &secondaryIdxOption{indexName, secondaryKey}
}

type deleteOptions struct {
	baseOptions
	expectedVersion *int64
	callContext     *model.CallContext
}

// DeleteOption represents an option for the [SyncClient.Delete] operation.
type DeleteOption interface {
	PutOption
	applyDelete(opts *deleteOptions)
}

func newDeleteOptions(opts []DeleteOption) *deleteOptions {
	deleteOpts := &deleteOptions{}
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

func (e *expectedVersionId) applyPut(opts *putOptions) {
	opts.expectedVersion = &e.versionId
}

func (e *expectedVersionId) applyDelete(opts *deleteOptions) {
	opts.expectedVersion = &e.versionId
}

type deleteRangeOptions struct {
	baseOptions
	callContext *model.CallContext
}

// DeleteRangeOption represents an option for the [SyncClient.Delete] operation.
type DeleteRangeOption interface {
	applyDeleteRange(opts *deleteRangeOptions)
}

func newDeleteRangeOptions(opts []DeleteRangeOption) *deleteRangeOptions {
	deleteRangeOpts := &deleteRangeOptions{}
	for _, opt := range opts {
		opt.applyDeleteRange(deleteRangeOpts)
	}
	return deleteRangeOpts
}

type listOptions struct {
	baseOptions

	secondaryIndexName *string
	showInternalKeys   bool
	endInclusive       bool
}

// ListOption represents an option for the [SyncClient.List] operation.
type ListOption interface {
	applyList(opts *listOptions)
	applyRangeScan(opts *rangeScanOptions)
	applyGet(opts *getOptions)
}

func newListOptions(opts []ListOption) *listOptions {
	listOpts := &listOptions{}
	for _, opt := range opts {
		opt.applyList(listOpts)
	}
	return listOpts
}

type useIndex struct {
	indexName string
}

func (u *useIndex) applyList(opts *listOptions) {
	opts.secondaryIndexName = &u.indexName
}

func (u *useIndex) applyRangeScan(opts *rangeScanOptions) {
	opts.secondaryIndexName = &u.indexName
}

func (u *useIndex) applyGet(opts *getOptions) {
	opts.secondaryIndexName = &u.indexName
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

func (u *showInternalKeys) applyList(opts *listOptions) {
	opts.showInternalKeys = u.showInternalKeys
}

func (u *showInternalKeys) applyRangeScan(opts *rangeScanOptions) {
	opts.showInternalKeys = u.showInternalKeys
}

func (*showInternalKeys) applyGet(*getOptions) {
	// No-op
}

// ShowInternalKeys controls where to list Oxia's own internal keys.
// By default, only user's keys are returned.
func ShowInternalKeys(show bool) ListOption {
	return &showInternalKeys{show}
}

// ///////////////////////////////////////////////////////////////////////////////////

type endInclusive struct{}

func (endInclusive) applyList(opts *listOptions) {
	opts.endInclusive = true
}

func (endInclusive) applyRangeScan(opts *rangeScanOptions) {
	opts.endInclusive = true
}

func (endInclusive) applyGet(*getOptions) {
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

type rangeScanOptions struct {
	listOptions
	includeValue bool
}

// RangeScanOption represents an option for the [SyncClient.RangeScan] operation.
type RangeScanOption interface {
	applyRangeScan(opts *rangeScanOptions)
}

func newRangeScanOptions(opts []RangeScanOption) *rangeScanOptions {
	rangeScanOpts := &rangeScanOptions{includeValue: true}
	for _, opt := range opts {
		opt.applyRangeScan(rangeScanOpts)
	}
	return rangeScanOpts
}

type getSequenceUpdatesOptions struct {
	baseOptions
}

// GetSequenceUpdatesOption represents an option for the [SyncClient.GetSequenceUpdates] operation.
type GetSequenceUpdatesOption interface {
	applyGetSequenceUpdates(opts *getSequenceUpdatesOptions)
}

func newGetSequenceUpdatesOptions(opts []GetSequenceUpdatesOption) *getSequenceUpdatesOptions {
	getSequenceUpdatesOptions := &getSequenceUpdatesOptions{}
	for _, opt := range opts {
		opt.applyGetSequenceUpdates(getSequenceUpdatesOptions)
	}
	return getSequenceUpdatesOptions
}
