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

// SplitShardResult is the result of [AdminClient].SplitShard.
//
//	SplitShardResult struct {
//		LeftChildShardId  int64
//		RightChildShardId int64
//		Error             error
//	}
type SplitShardResult = client.SplitShardResult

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
