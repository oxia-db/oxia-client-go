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
	"github.com/pkg/errors"

	"github.com/oxia-db/oxia-client-go/internal/client"
)

var (
	ErrUnauthorized = errors.New("unauthorized")

	ErrUnauthenticated = errors.New("unauthenticated")

	ErrUnknown = errors.New("unknown")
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

// Errors of the options of a client that are not valid.
var (
	ErrInvalidOptionBatchLinger         = errors.New("BatchLinger must be greater than or equal to zero")
	ErrInvalidOptionMaxRequestsPerBatch = errors.New("MaxRequestsPerBatch must be greater than zero")
	ErrInvalidOptionMaxBatchSize        = errors.New("MaxBatchSize must be greater than zero")
	ErrInvalidOptionRequestTimeout      = errors.New("RequestTimeout must be greater than zero")
	ErrInvalidOptionSessionTimeout      = errors.New("SessionTimeout must be greater than zero")
	ErrInvalidOptionIdentity            = errors.New("Identity must be non-empty")
	ErrInvalidOptionNamespace           = errors.New("Namespace cannot be empty")
	ErrInvalidOptionTLS                 = errors.New("Tls cannot be empty")
	ErrInvalidOptionAuthentication      = errors.New("Authentication cannot be empty")
)
