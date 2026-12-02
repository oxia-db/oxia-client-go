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
	commonbatch "github.com/oxia-db/oxia-client-go/internal/common/batch"
	"github.com/oxia-db/oxia-client-go/internal/common/constant"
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
var ErrShuttingDown = commonbatch.ErrShuttingDown
