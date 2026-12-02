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
	"errors"

	pkgerrors "github.com/pkg/errors"

	"github.com/oxia-db/oxia-client-go/internal/batch"
	commonbatch "github.com/oxia-db/oxia-client-go/internal/common/batch"
	"github.com/oxia-db/oxia-client-go/internal/common/constant"
)

var (
	ErrUnauthorized = errors.New("unauthorized")

	ErrUnauthenticated = errors.New("unauthenticated")

	ErrUnknown = errors.New("unknown")
)

var (
	// ErrKeyNotFound A record associated with the specified key was not found.
	ErrKeyNotFound = errors.New("key not found")
	// ErrUnexpectedVersionId The expected version id passed as a condition does not match
	// the current version id of the stored record.
	ErrUnexpectedVersionId = errors.New("unexpected version id")

	ErrInvalidOptions = errors.New("invalid options")
	// ErrRequestTooLarge is returned when a request is larger than the maximum batch size.
	ErrRequestTooLarge = batch.ErrRequestTooLarge
	// ErrUnknownStatus Unknown error.
	ErrUnknownStatus = errors.New("unknown status")
	// ErrEndInclusiveUnsupported A List or a RangeScan with [EndInclusive] went
	// to a shard whose leader excluded the end of the range: its server is
	// older, or not all the servers of the shard support it yet.
	ErrEndInclusiveUnsupported = errors.New("the shard does not support an inclusive end of range")
)

// Errors that the servers return to the operations of the clients. Match them
// with [errors.Is].
var (
	// ErrAborted is returned when the server aborted the operation.
	ErrAborted = constant.ErrAborted
	// ErrInvalidSessionTimeout is returned when the server refuses the session
	// timeout of the client.
	ErrInvalidSessionTimeout = constant.ErrInvalidSessionTimeout
	// ErrSessionNotFound is returned when the session of the client expired.
	ErrSessionNotFound = constant.ErrSessionNotFound
	// ErrNamespaceNotFound is returned when the namespace doesn't exist.
	ErrNamespaceNotFound = constant.ErrNamespaceNotFound
	// ErrShardNotFound is returned when the server doesn't have the shard.
	ErrShardNotFound = constant.ErrShardNotFound
	// ErrNotificationsNotEnabled is returned when the notifications are
	// disabled on the namespace.
	ErrNotificationsNotEnabled = constant.ErrNotificationsNotEnabled
	// ErrNodeIsNotLeader is returned when the server isn't the leader of the
	// shard.
	ErrNodeIsNotLeader = constant.ErrNodeIsNotLeader
	// ErrNotInitialized is returned when the server isn't initialized yet.
	ErrNotInitialized = constant.ErrNotInitialized
	// ErrResourceConflict is returned when the operation conflicts with the
	// current state of the resource.
	ErrResourceConflict = constant.ErrResourceConflict
	// ErrResourceUnavailable is returned when the resource can't be used at
	// the moment.
	ErrResourceUnavailable = constant.ErrResourceUnavailable
)

// ErrShuttingDown is returned by the operations that are still pending when the
// client is closed.
var (
	ErrShuttingDown = commonbatch.ErrShuttingDown
)

// Errors of the options of a client that are not valid.
var (
	ErrInvalidOptionBatchLinger         = pkgerrors.New("BatchLinger must be greater than or equal to zero")
	ErrInvalidOptionMaxRequestsPerBatch = pkgerrors.New("MaxRequestsPerBatch must be greater than zero")
	ErrInvalidOptionMaxBatchSize        = pkgerrors.New("MaxBatchSize must be greater than zero")
	ErrInvalidOptionRequestTimeout      = pkgerrors.New("RequestTimeout must be greater than zero")
	ErrInvalidOptionSessionTimeout      = pkgerrors.New("SessionTimeout must be greater than zero")
	ErrInvalidOptionIdentity            = pkgerrors.New("Identity must be non-empty")
	ErrInvalidOptionNamespace           = pkgerrors.New("Namespace cannot be empty")
	ErrInvalidOptionTLS                 = pkgerrors.New("Tls cannot be empty")
	ErrInvalidOptionAuthentication      = pkgerrors.New("Authentication cannot be empty")
)
