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
	"github.com/oxia-db/oxia-client-go/internal/client"
)

// SplitShardResult is the result of [AdminClient].SplitShard.
//
//	SplitShardResult struct {
//		LeftChildShardId  int64
//		RightChildShardId int64
//		Error             error
//	}
type SplitShardResult = client.SplitShardResult

var (
	ErrUnauthorized = client.ErrUnauthorized

	ErrUnauthenticated = client.ErrUnauthenticated

	ErrUnknown = client.ErrUnknown
)

// ModifyFunc is the transformation function to apply on ReadModifyUpdate.
type ModifyFunc[Value any] = client.ModifyFunc[Value]

// SerializeFunc is the serialization function. eg: [json.Marshall].
type SerializeFunc = client.SerializeFunc

// DeserializeFunc is the deserialization function. eg: [json.Unmarshall].
type DeserializeFunc = client.DeserializeFunc

// Optional represents a wrapper for some value that can be present or not.
//
//	Optional interface {
//		Present() bool
//		Empty() bool
//		Get() (value T, ok bool)
//		MustGet() T
//	}
type Optional[T any] = client.Optional[T]

const (
	// VersionIdNotExists represent the VersionId of a non-existing record.
	VersionIdNotExists = client.VersionIdNotExists
)

var (
	// ErrKeyNotFound A record associated with the specified key was not found.
	ErrKeyNotFound = client.ErrKeyNotFound
	// ErrUnexpectedVersionId The expected version id passed as a condition does not match
	// the current version id of the stored record.
	ErrUnexpectedVersionId = client.ErrUnexpectedVersionId

	ErrInvalidOptions = client.ErrInvalidOptions
	// ErrRequestTooLarge is returned when a request is larger than the maximum batch size.
	ErrRequestTooLarge = client.ErrRequestTooLarge
	// ErrUnknownStatus Unknown error.
	ErrUnknownStatus = client.ErrUnknownStatus
	// ErrEndInclusiveUnsupported A List or a RangeScan with [EndInclusive] went
	// to a shard whose leader excluded the end of the range: its server is
	// older, or not all the servers of the shard support it yet.
	ErrEndInclusiveUnsupported = client.ErrEndInclusiveUnsupported
)

// Version includes some information regarding the state of a record.
//
//	Version struct {
//		VersionId int64
//		CreatedTimestamp uint64
//		ModifiedTimestamp uint64
//		ModificationsCount int64
//		Ephemeral bool
//		SessionId int64
//		ClientIdentity string
//	}
type Version = client.Version

// PutResult structure is wrapping the version information for the result
// of a `Put` operation and an eventual error in the [AsyncClient].
//
//	PutResult struct {
//		Key string
//		Version Version
//		Err error
//	}
type PutResult = client.PutResult

// GetResult structure is wrapping a record, with its Key and Value, its version information and
// an eventual error as results for a `Get` operation in the [AsyncClient].
//
//	GetResult struct {
//		Key string
//		Value []byte
//		Version Version
//		Err error
//	}
type GetResult = client.GetResult

// ListResult structure is wrapping a list of keys, and a potential error as
// results for a `List` operation in the [AsyncClient].
//
//	ListResult struct {
//		Keys []string
//		Err error
//	}
type ListResult = client.ListResult

// Notifications allow applications to receive the feed of changes
// that are happening in the Oxia database.
//
//	Notifications interface {
//		io.Closer
//		Ch() <-chan *Notification
//	}
type Notifications = client.Notifications

// NotificationType represents the type of the notification event.
type NotificationType = client.NotificationType

const (
	// KeyCreated A record that didn't exist was created.
	KeyCreated = client.KeyCreated
	// KeyModified An existing record was modified.
	KeyModified = client.KeyModified
	// KeyDeleted A record was deleted.
	KeyDeleted = client.KeyDeleted
	// KeyRangeRangeDeleted A range of keys was deleted.
	KeyRangeRangeDeleted = client.KeyRangeRangeDeleted
	// NotificationsMissed The subscription missed notifications: the server
	// deleted them, after their retention time, before the subscription could
	// read them. Any record can have changed without a notification since the
	// ones received before. Key and KeyRangeEnd are empty.
	NotificationsMissed = client.NotificationsMissed
)

// Notification represents one change in the Oxia database.
//
//	Notification struct {
//		Type NotificationType
//		Key string
//		VersionId int64
//		KeyRangeEnd string
//	}
type Notification = client.Notification

// Errors that the servers return to the operations of the clients. Match them
// with [errors.Is].
var (
	// ErrAborted is returned when the server aborted the operation.
	ErrAborted = client.ErrAborted
	// ErrInvalidSessionTimeout is returned when the server refuses the session
	// timeout of the client.
	ErrInvalidSessionTimeout = client.ErrInvalidSessionTimeout
	// ErrSessionNotFound is returned when the session of the client expired.
	ErrSessionNotFound = client.ErrSessionNotFound
	// ErrNamespaceNotFound is returned when the namespace doesn't exist.
	ErrNamespaceNotFound = client.ErrNamespaceNotFound
	// ErrShardNotFound is returned when the server doesn't have the shard.
	ErrShardNotFound = client.ErrShardNotFound
	// ErrNotificationsNotEnabled is returned when the notifications are
	// disabled on the namespace.
	ErrNotificationsNotEnabled = client.ErrNotificationsNotEnabled
	// ErrNodeIsNotLeader is returned when the server isn't the leader of the
	// shard.
	ErrNodeIsNotLeader = client.ErrNodeIsNotLeader
	// ErrNotInitialized is returned when the server isn't initialized yet.
	ErrNotInitialized = client.ErrNotInitialized
	// ErrResourceConflict is returned when the operation conflicts with the
	// current state of the resource.
	ErrResourceConflict = client.ErrResourceConflict
	// ErrResourceUnavailable is returned when the resource can't be used at
	// the moment.
	ErrResourceUnavailable = client.ErrResourceUnavailable
)

// ErrShuttingDown is returned by the operations that are still pending when the
// client is closed.
var (
	ErrShuttingDown = client.ErrShuttingDown
)

type Failure = client.Failure

const (
	DizzyShardManager = client.DizzyShardManager
)

const (
	DefaultBatchLinger = client.DefaultBatchLinger

	DefaultMaxRequestsPerBatch = client.DefaultMaxRequestsPerBatch

	DefaultMaxBatchSize = client.DefaultMaxBatchSize

	DefaultRequestTimeout = client.DefaultRequestTimeout

	DefaultSessionTimeout = client.DefaultSessionTimeout

	DefaultNamespace = client.DefaultNamespace
)

var (
	ErrInvalidOptionBatchLinger = client.ErrInvalidOptionBatchLinger

	ErrInvalidOptionMaxRequestsPerBatch = client.ErrInvalidOptionMaxRequestsPerBatch

	ErrInvalidOptionMaxBatchSize = client.ErrInvalidOptionMaxBatchSize

	ErrInvalidOptionRequestTimeout = client.ErrInvalidOptionRequestTimeout

	ErrInvalidOptionSessionTimeout = client.ErrInvalidOptionSessionTimeout

	ErrInvalidOptionIdentity = client.ErrInvalidOptionIdentity

	ErrInvalidOptionNamespace = client.ErrInvalidOptionNamespace

	ErrInvalidOptionTLS = client.ErrInvalidOptionTLS

	ErrInvalidOptionAuthentication = client.ErrInvalidOptionAuthentication
)

// ServiceResolver resolves a service name to a set of network addresses.
//
// Resolve may be called multiple times with different endpoints and
// concurrently. Implementations must be safe for concurrent use.
// The caller owns the resolver's lifecycle.
type ServiceResolver interface {
	// Scheme returns the URI scheme handled by this resolver (e.g. "dns", "tls").
	Scheme() string

	// Resolve resolves the given endpoint and calls updater with the addresses.
	// The updater must be called at least once, and again whenever addresses change.
	// Resolve must return promptly; launch long-running work in a goroutine.
	Resolve(endpoint string, updater AddressUpdater)
}

// AddressUpdater is a callback that the ServiceResolver uses to push
// updated addresses to the underlying transport.
//
// If an error is returned, the resolver should try to resolve the
// target again. The resolver should use a backoff timer to prevent
// overloading the server with requests. If a resolver is certain that
// reresolving will not change the result, e.g. because it is
// a watch-based resolver, returned errors can be ignored.
type AddressUpdater = client.AddressUpdater

// WithDialResolver configures the client to use a custom ServiceResolver
// for discovering server addresses.
func WithDialResolver(sr ServiceResolver) ClientOption {
	return client.WithDialResolver(sr)
}
