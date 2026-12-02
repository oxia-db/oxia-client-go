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

import "github.com/oxia-db/oxia-client-go/internal/client"

// SplitShardResult is the result of [AdminClient.SplitShard].
//
//	type SplitShardResult struct {
//		// LeftChildShardId is the id of the shard that takes the lower hashes.
//		LeftChildShardId int64
//		// RightChildShardId is the id of the shard that takes the higher hashes.
//		RightChildShardId int64
//		// Error is the error of the operation, or nil. The ids are 0 with it.
//		Error error
//	}
type SplitShardResult = client.SplitShardResult

// ModifyFunc computes the new value of a record from its current value, which is
// empty if the record doesn't exist. See [Cache.ReadModifyUpdate].
//
//	type ModifyFunc[Value any] func(v Optional[Value]) (Value, error)
type ModifyFunc[Value any] = client.ModifyFunc[Value]

// SerializeFunc converts a value to bytes, as [encoding/json.Marshal] does.
//
//	type SerializeFunc func(value any) ([]byte, error)
type SerializeFunc = client.SerializeFunc

// DeserializeFunc converts bytes to the value that its second argument points
// to, as [encoding/json.Unmarshal] does.
//
//	type DeserializeFunc func(data []byte, value any) error
type DeserializeFunc = client.DeserializeFunc

// Optional is a value that can be missing.
//
//	type Optional[T any] interface {
//		// Present tells if there is a value.
//		Present() bool
//		// Empty tells if there is no value.
//		Empty() bool
//		// Get returns the value, and whether there is one.
//		Get() (value T, ok bool)
//		// MustGet returns the value, and panics if there is none.
//		MustGet() T
//	}
type Optional[T any] = client.Optional[T]

const (
	// VersionIdNotExists is the version id of a record that doesn't exist.
	// ExpectedVersionId(VersionIdNotExists) makes a Put succeed only if it
	// creates the record, as [ExpectedRecordNotExists] does.
	VersionIdNotExists = client.VersionIdNotExists
)

// Version describes the state of a record.
//
//	type Version struct {
//		// VersionId identifies this version of the record. Pass it to
//		// ExpectedVersionId to make a Put or a Delete conditional. It is only
//		// meaningful for its key: don't rely on its actual value, which is not
//		// the number of changes of the record.
//		VersionId int64
//		// CreatedTimestamp is when the record was created, in milliseconds
//		// since the Unix epoch. A record that is deleted and created again
//		// has a new one.
//		CreatedTimestamp uint64
//		// ModifiedTimestamp is when the record was last modified, in
//		// milliseconds since the Unix epoch.
//		ModifiedTimestamp uint64
//		// ModificationsCount is the number of modifications since the record
//		// was created. It restarts at 0 when the record is deleted and created
//		// again.
//		ModificationsCount int64
//		// Ephemeral tells if the record is ephemeral.
//		Ephemeral bool
//		// SessionId is the session of an ephemeral record, and 0 for the
//		// others.
//		SessionId int64
//		// ClientIdentity is the identity of the client that last modified an
//		// ephemeral record, and empty for the others. See WithIdentity.
//		ClientIdentity string
//	}
type Version = client.Version

// PutResult is the result of [AsyncClient.Put].
//
//	type PutResult struct {
//		// Key is the key of the record, which the server generates with
//		// SequenceKeysDeltas.
//		Key string
//		// Version is the new version of the record.
//		Version Version
//		// Err is the error of the operation, or nil. The other fields are not
//		// set with it.
//		Err error
//	}
type PutResult = client.PutResult

// GetResult is the result of [AsyncClient.Get], and each of the results of
// [AsyncClient.RangeScan] and [SyncClient.RangeScan].
//
//	type GetResult struct {
//		// Key is the key of the record.
//		Key string
//		// Value is the value of the record. It is not set with
//		// IncludeValue(false).
//		Value []byte
//		// Version is the version of the record.
//		Version Version
//		// Err is the error of the operation, or nil. The other fields are not
//		// set with it.
//		Err error
//	}
type GetResult = client.GetResult

// ListResult is each of the results of [AsyncClient.List].
//
//	type ListResult struct {
//		// Keys are some of the keys in the range.
//		Keys []string
//		// Err is the error of a shard, or nil. Keys is not set with it.
//		Err error
//	}
type ListResult = client.ListResult

// Notifications is a subscription to the changes of the records of a namespace.
// See [SyncClient.GetNotifications].
//
// The notifications of a key come in the order of its changes. There is no order
// across the keys, and several changes of a key that are written together can be
// reported as one. The subscription is resumed when it is interrupted,
// and reports a [NotificationsMissed] if it can't get the changes in between.
//
//	type Notifications interface {
//		// Close ends the subscription and closes the channel. The
//		// notifications that were not read are dropped.
//		io.Closer
//		// Ch returns the channel of the notifications. It is closed once the
//		// subscription or the client is closed.
//		Ch() <-chan *Notification
//	}
type Notifications = client.Notifications

// NotificationType is the type of a [Notification]. It is an integer, whose
// String method returns the name of the type.
type NotificationType = client.NotificationType

const (
	// KeyCreated is the type of the creation of a record.
	KeyCreated = client.KeyCreated

	// KeyModified is the type of the modification of an existing record.
	KeyModified = client.KeyModified

	// KeyDeleted is the type of the deletion of a record.
	KeyDeleted = client.KeyDeleted

	// KeyRangeRangeDeleted is the type of the deletion of a range of keys, from
	// Key to KeyRangeEnd. Each shard reports its own part of the deletion.
	KeyRangeRangeDeleted = client.KeyRangeRangeDeleted

	// NotificationsMissed is the type reported when the subscription missed
	// notifications: the server deleted them, after their retention time, before
	// the subscription could read them, or sent one of a type that this version
	// of the client doesn't know. Any record can have changed without a
	// notification since the ones received before. Key and KeyRangeEnd are
	// empty.
	NotificationsMissed = client.NotificationsMissed
)

// Notification is a change of a record, or of a range of records.
//
//	type Notification struct {
//		// Type is the type of the change.
//		Type NotificationType
//		// Key is the key of the record, or the start (included) of the range
//		// for KeyRangeRangeDeleted.
//		Key string
//		// VersionId is the version of the record after the change. It is -1
//		// when no record is left or none is concerned: for KeyDeleted,
//		// KeyRangeRangeDeleted and NotificationsMissed.
//		VersionId int64
//		// KeyRangeEnd is the end (excluded) of the range for
//		// KeyRangeRangeDeleted. If it is empty, the range has all the records
//		// from Key on.
//		KeyRangeEnd string
//	}
type Notification = client.Notification

// Failure is a failure that [WithFailureInjection] injects. It is for tests
// only.
type Failure = client.Failure

const (
	// DizzyShardManager makes the client send the requests of every shard to
	// the service address, instead of the leader of the shard. It is for tests
	// only.
	DizzyShardManager = client.DizzyShardManager
)

const (
	// DefaultBatchLinger is the batch linger of an [AsyncClient] without
	// [WithBatchLinger]: 5 milliseconds. It is zero for a [SyncClient].
	DefaultBatchLinger = client.DefaultBatchLinger

	// DefaultMaxRequestsPerBatch is the maximum number of requests of a batch
	// without [WithMaxRequestsPerBatch]: 1000.
	DefaultMaxRequestsPerBatch = client.DefaultMaxRequestsPerBatch

	// DefaultMaxBatchSize is the maximum size of a batch of writes, in bytes:
	// 128 KiB. A larger request is sent in a batch of its own.
	DefaultMaxBatchSize = client.DefaultMaxBatchSize

	// DefaultRequestTimeout is the request timeout without
	// [WithRequestTimeout]: 30 seconds.
	DefaultRequestTimeout = client.DefaultRequestTimeout

	// DefaultSessionTimeout is the session timeout without
	// [WithSessionTimeout]: 15 seconds.
	DefaultSessionTimeout = client.DefaultSessionTimeout

	// DefaultNamespace is the namespace without [WithNamespace]: "default".
	DefaultNamespace = client.DefaultNamespace
)
