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

// Errors of the [AdminClient]. They wrap the gRPC error of the coordinator.
// Match them with [errors.Is].
var (
	// ErrUnauthorized is returned when the caller isn't allowed to perform the
	// operation.
	ErrUnauthorized = client.ErrUnauthorized

	// ErrUnauthenticated is returned when the credentials are missing or not
	// valid.
	ErrUnauthenticated = client.ErrUnauthenticated

	// ErrUnknown is returned for all the other errors. The gRPC error that it
	// wraps tells them apart.
	ErrUnknown = client.ErrUnknown
)

// Errors of the operations of [SyncClient] and [AsyncClient]. Match them with
// [errors.Is].
var (
	// ErrKeyNotFound is returned when there is no record for the key.
	ErrKeyNotFound = client.ErrKeyNotFound

	// ErrUnexpectedVersionId is returned when the version of the record isn't
	// the one that [ExpectedVersionId] expects, or when the record exists and
	// [ExpectedRecordNotExists] expects that it doesn't.
	ErrUnexpectedVersionId = client.ErrUnexpectedVersionId

	// ErrInvalidOptions is returned when the arguments of an operation, or their
	// combination, are not valid.
	ErrInvalidOptions = client.ErrInvalidOptions

	// ErrRequestTooLarge is not returned: a request larger than
	// [DefaultMaxBatchSize] is sent in a batch of its own.
	ErrRequestTooLarge = client.ErrRequestTooLarge

	// ErrUnknownStatus is returned when the server responds with a status that
	// has no error of its own, for example to an [Ephemeral] Put whose session
	// expired.
	ErrUnknownStatus = client.ErrUnknownStatus

	// ErrEndInclusiveUnsupported is returned by a List or a RangeScan with
	// [EndInclusive] when the leader of a shard excluded the end of the range:
	// its server is older, or not all the servers of the shard support it yet.
	ErrEndInclusiveUnsupported = client.ErrEndInclusiveUnsupported
)

// Errors that the servers return to the operations of [SyncClient] and
// [AsyncClient]. The client retries the temporary ones, until the request
// timeout. Match them with [errors.Is].
var (
	// ErrAborted is returned when the server aborted the operation. It is
	// temporary.
	ErrAborted = client.ErrAborted

	// ErrInvalidSessionTimeout is returned by an [Ephemeral] Put when the server
	// refuses the timeout of [WithSessionTimeout].
	ErrInvalidSessionTimeout = client.ErrInvalidSessionTimeout

	// ErrSessionNotFound is the error of a server on which the session of the
	// client expired. An [Ephemeral] Put fails with [ErrUnknownStatus] then.
	ErrSessionNotFound = client.ErrSessionNotFound

	// ErrNamespaceNotFound is returned when the namespace of [WithNamespace]
	// doesn't exist.
	ErrNamespaceNotFound = client.ErrNamespaceNotFound

	// ErrShardNotFound is returned when the shard of the operation doesn't
	// exist.
	ErrShardNotFound = client.ErrShardNotFound

	// ErrNotificationsNotEnabled is returned when the notifications are disabled
	// on the namespace.
	ErrNotificationsNotEnabled = client.ErrNotificationsNotEnabled

	// ErrNodeIsNotLeader is returned when the server isn't the leader of the
	// shard, for example during an election. It is temporary.
	ErrNodeIsNotLeader = client.ErrNodeIsNotLeader

	// ErrNotInitialized is returned when the server isn't initialized yet. It is
	// temporary.
	ErrNotInitialized = client.ErrNotInitialized

	// ErrResourceConflict is returned when the operation conflicts with the
	// current state of the resource.
	ErrResourceConflict = client.ErrResourceConflict

	// ErrResourceUnavailable is returned when the resource can't be used at the
	// moment. It is temporary.
	ErrResourceUnavailable = client.ErrResourceUnavailable
)

// ErrShuttingDown is returned by the operations that are still pending when the
// client is closed. The ones issued after also fail, possibly with another error.
var (
	ErrShuttingDown = client.ErrShuttingDown
)

// Errors of [NewAsyncClient] and [NewSyncClient] when an option is not valid.
// Match them with [errors.Is].
var (
	// ErrInvalidOptionBatchLinger is returned when the duration of
	// [WithBatchLinger] is negative.
	ErrInvalidOptionBatchLinger = client.ErrInvalidOptionBatchLinger

	// ErrInvalidOptionMaxRequestsPerBatch is returned when the number of
	// [WithMaxRequestsPerBatch] isn't positive.
	ErrInvalidOptionMaxRequestsPerBatch = client.ErrInvalidOptionMaxRequestsPerBatch

	// ErrInvalidOptionMaxBatchSize is not returned: no option sets the maximum
	// size of a batch.
	ErrInvalidOptionMaxBatchSize = client.ErrInvalidOptionMaxBatchSize

	// ErrInvalidOptionRequestTimeout is returned when the duration of
	// [WithRequestTimeout] isn't positive.
	ErrInvalidOptionRequestTimeout = client.ErrInvalidOptionRequestTimeout

	// ErrInvalidOptionSessionTimeout is returned when the duration of
	// [WithSessionTimeout] isn't positive.
	ErrInvalidOptionSessionTimeout = client.ErrInvalidOptionSessionTimeout

	// ErrInvalidOptionIdentity is returned when the identity of [WithIdentity]
	// is empty.
	ErrInvalidOptionIdentity = client.ErrInvalidOptionIdentity

	// ErrInvalidOptionNamespace is returned when the namespace of
	// [WithNamespace] is empty.
	ErrInvalidOptionNamespace = client.ErrInvalidOptionNamespace

	// ErrInvalidOptionTLS is returned when the configuration of [WithTLS] is
	// nil.
	ErrInvalidOptionTLS = client.ErrInvalidOptionTLS

	// ErrInvalidOptionAuthentication is returned when the value of
	// [WithAuthentication] is nil.
	ErrInvalidOptionAuthentication = client.ErrInvalidOptionAuthentication
)
