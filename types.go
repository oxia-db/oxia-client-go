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

import "io"

const (
	// VersionIdNotExists represent the VersionId of a non-existing record.
	VersionIdNotExists int64 = -1
)

// Version includes some information regarding the state of a record.
type Version struct {
	// VersionId represents an identifier that can be used to refer to a particular version
	// of a record.
	// Applications shouldn't make assumptions on the actual values of the VersionId. VersionIds
	// are only meaningful for a given key and don't reflect the number of changes that were made
	// on a given record.
	// Applications can use the VersionId when making [SyncClient.Put] or [SyncClient.Delete]
	// operations by passing an [ExpectedVersionId] option.
	VersionId int64

	// The time when the record was last created
	// (If the record gets deleted and recreated, it will have a new CreatedTimestamp value)
	CreatedTimestamp uint64

	// The time when the record was last modified
	ModifiedTimestamp uint64

	// The number of modifications to the record since it was last created
	// (If the record gets deleted and recreated, the ModificationsCount will restart at 0)
	ModificationsCount int64

	// Whether the record is ephemeral. See [Ephemeral]
	Ephemeral bool

	// For ephemeral records, the identifier of the session to which this record lifecycle
	// is attached to. Non-ephemeral records will always report 0.
	SessionId int64

	// For ephemeral records, the unique identity of the Oxia client that did last modify it.
	// It will be empty for all non-ephemeral records.
	ClientIdentity string
}

// PutResult structure is wrapping the version information for the result
// of a `Put` operation and an eventual error in the [AsyncClient].
type PutResult struct {
	// The Key of the inserted record
	Key string

	// The Version information
	Version Version

	// The error if the `Put` operation failed
	Err error
}

// GetResult structure is wrapping a record, with its Key and Value, its version information and
// an eventual error as results for a `Get` operation in the [AsyncClient].
type GetResult struct {
	// Key is the key of the record
	Key string

	// Value is the value of the record
	Value []byte

	// The version information
	Version Version

	// The error if the `Get` operation failed
	Err error
}

// ListResult structure is wrapping a list of keys, and a potential error as
// results for a `List` operation in the [AsyncClient].
type ListResult struct {
	// The list of keys returned by [List]
	Keys []string
	// The eventual error in the [List] operation
	Err error
}

// Notifications allow applications to receive the feed of changes
// that are happening in the Oxia database.
type Notifications interface {
	io.Closer

	// Ch exposes the channel where all the notification events are published
	Ch() <-chan *Notification
}

// NotificationType represents the type of the notification event.
type NotificationType int

const (
	// KeyCreated A record that didn't exist was created.
	KeyCreated NotificationType = iota
	// KeyModified An existing record was modified.
	KeyModified
	// KeyDeleted A record was deleted.
	KeyDeleted
	// KeyRangeRangeDeleted A range of keys was deleted.
	KeyRangeRangeDeleted
	// NotificationsMissed The subscription missed notifications: the server
	// deleted them, after their retention time, before the subscription could
	// read them. Any record can have changed without a notification since the
	// ones received before. Key and KeyRangeEnd are empty.
	NotificationsMissed
)

func (n NotificationType) String() string {
	switch n {
	case KeyCreated:
		return "KeyCreated"
	case KeyModified:
		return "KeyModified"
	case KeyDeleted:
		return "KeyDeleted"
	case KeyRangeRangeDeleted:
		return "KeyRangeRangeDeleted"
	case NotificationsMissed:
		return "NotificationsMissed"
	}

	return "Unknown"
}

// Notification represents one change in the Oxia database.
type Notification struct {
	// The type of the modification
	Type NotificationType

	// The Key of the record to which the notification is referring
	Key string

	// The current VersionId of the record, or -1 for a KeyDeleted event
	VersionId int64

	// In case of a KeyRangeRangeDeleted notification, this would represent
	// the end (excluded) of the range of keys. An empty KeyRangeEnd covers all
	// the records from Key on.
	KeyRangeEnd string
}

type Failure int

const DizzyShardManager Failure = 1
